//! gRPC transport layer — translates proto ↔ domain types and delegates to QuotaService.
//! Mirrors the pattern of authz servicer.py.

use std::sync::Arc;

use tonic::{Request, Response, Status};
use tracing::instrument;

use crate::{
    domain::{CheckResult, DenyReason, QuotaEntry, QuotaError, ResourceDelta},
    repository::traits::QuotaRepository,
    service::QuotaService,
};

// Include the generated proto code
// tonic 0.12 generates client methods whose tonic::Status error triggers
// result_large_err on Rust 1.98; this module is regenerated at build time.
#[allow(clippy::result_large_err)]
pub mod proto {
    tonic::include_proto!("opens3.quota.v1");

    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/quota_descriptor.bin"));
}

use proto::{
    health_check_response::ServingStatus, quota_service_server::QuotaService as QuotaServiceTrait,
    CheckQuotaRequest, CheckQuotaResponse, DeleteSubjectRequest, DeleteSubjectResponse, DenyCode,
    GetQuotaRequest, GetQuotaResponse, GetUsageRequest, GetUsageResponse, HealthCheckRequest,
    HealthCheckResponse, ResourceUsage, SetQuotaRequest, SetQuotaResponse, UpdateUsageRequest,
    UpdateUsageResponse,
};

use proto::quota_ledger_client::QuotaLedgerClient;
use tonic::transport::Channel;

// UUID subjects belong to the catalog. Never serve them from a stale Redis
// snapshot or allow a legacy delta to create a second source of truth.
fn managed(subject: &str) -> bool {
    matches!(subject.split_once(':'), Some(("user" | "bucket", id)) if uuid::Uuid::parse_str(id).is_ok())
}

pub struct GrpcHandler<R: QuotaRepository> {
    service: Arc<QuotaService<R>>,
    ledger: QuotaLedgerClient<Channel>,
}

impl<R: QuotaRepository> GrpcHandler<R> {
    pub fn new(service: Arc<QuotaService<R>>, channel: Channel) -> Self {
        Self {
            service,
            ledger: QuotaLedgerClient::new(channel),
        }
    }

    async fn limits(&self, subject: &str) -> Result<GetQuotaResponse, Status> {
        let cfg = crate::config::get();
        let limit = self
            .service
            .persisted_limit(subject)
            .await
            .map_err(|_| Status::unavailable("quota limits unavailable"))?
            .unwrap_or_else(|| {
                if subject.starts_with("user:") {
                    QuotaEntry {
                        bytes_limit: cfg.default_user_bytes_limit,
                        objects_limit: cfg.default_user_objects_limit,
                        buckets_limit: cfg.default_user_buckets_limit,
                    }
                } else {
                    QuotaEntry {
                        bytes_limit: cfg.default_bucket_bytes_limit,
                        objects_limit: cfg.default_bucket_objects_limit,
                        buckets_limit: -1,
                    }
                }
            });
        Ok(GetQuotaResponse {
            bytes_limit: limit.bytes_limit,
            objects_limit: limit.objects_limit,
            buckets_limit: limit.buckets_limit,
        })
    }
}

#[tonic::async_trait]
impl<R: QuotaRepository> QuotaServiceTrait for GrpcHandler<R> {
    async fn reserve_upload(
        &self,
        request: Request<proto::ReserveUploadRequest>,
    ) -> Result<Response<CheckQuotaResponse>, Status> {
        let upload = request.into_inner();
        let owner_key = format!("user:{}", upload.owner_id);
        let bucket_key = format!("bucket:{}", upload.bucket_id);
        let (owner, bucket) = tokio::try_join!(self.limits(&owner_key), self.limits(&bucket_key))?;
        self.ledger
            .clone()
            .reserve(proto::ReserveRequest {
                upload: Some(upload),
                owner_limits: Some(owner),
                bucket_limits: Some(bucket),
            })
            .await
    }

    async fn create_bucket(
        &self,
        request: Request<proto::CreateBucketRequest>,
    ) -> Result<Response<proto::CreateBucketResponse>, Status> {
        let bucket = request.into_inner();
        let limits = self.limits(&format!("user:{}", bucket.owner_id)).await?;
        self.ledger
            .clone()
            .create_limited_bucket(proto::CreateLimitedBucketRequest {
                bucket: Some(bucket),
                buckets_limit: limits.buckets_limit,
            })
            .await
    }

    #[instrument(
        skip(self, request), name = "grpc.check_quota",
        fields(subject_id = tracing::field::Empty, allowed = tracing::field::Empty)
    )]
    async fn check_quota(
        &self,
        request: Request<CheckQuotaRequest>,
    ) -> Result<Response<CheckQuotaResponse>, Status> {
        let req = request.into_inner();
        let span = tracing::Span::current();
        span.record("subject_id", req.subject_id.as_str());

        if managed(&req.subject_id) || managed(&req.bucket_id) {
            return Err(Status::failed_precondition(
                "catalog usage requires an upload operation",
            ));
        }
        let delta = proto_delta_to_domain(req.delta.unwrap_or_default());
        let bucket_id = if req.bucket_id.is_empty() {
            None
        } else {
            Some(req.bucket_id.as_str())
        };

        match self.service.check_quota(&req.subject_id, bucket_id, &delta) {
            Ok(CheckResult::Allowed) => {
                span.record("allowed", true);
                Ok(Response::new(CheckQuotaResponse {
                    allowed: true,
                    code: DenyCode::Unspecified.into(),
                    reason: String::new(),
                }))
            }
            Ok(CheckResult::Denied(reason)) => {
                span.record("allowed", false);
                let (code, reason_str) = deny_reason_to_proto(&reason);
                Ok(Response::new(CheckQuotaResponse {
                    allowed: false,
                    code: code.into(),
                    reason: reason_str,
                }))
            }
            Err(QuotaError::InvalidArgument(msg)) => Err(Status::invalid_argument(msg)),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(
        skip(self, request), name = "grpc.update_usage",
        fields(subject_id = tracing::field::Empty)
    )]
    async fn update_usage(
        &self,
        request: Request<UpdateUsageRequest>,
    ) -> Result<Response<UpdateUsageResponse>, Status> {
        let req = request.into_inner();
        tracing::Span::current().record("subject_id", req.subject_id.as_str());

        if managed(&req.subject_id) || managed(&req.bucket_id) {
            return Err(Status::failed_precondition(
                "catalog usage requires an upload operation",
            ));
        }
        let delta = proto_delta_to_domain(req.delta.unwrap_or_default());
        let bucket_id = if req.bucket_id.is_empty() {
            None
        } else {
            Some(req.bucket_id.as_str())
        };

        self.service
            .update_usage(&req.subject_id, bucket_id, &delta)
            .map_err(|e| match e {
                QuotaError::InvalidArgument(m) => Status::invalid_argument(m),
                other => Status::internal(other.to_string()),
            })?;

        Ok(Response::new(UpdateUsageResponse {}))
    }

    #[instrument(
        skip(self, request), name = "grpc.get_usage",
        fields(subject_id = tracing::field::Empty)
    )]
    async fn get_usage(
        &self,
        request: Request<GetUsageRequest>,
    ) -> Result<Response<GetUsageResponse>, Status> {
        let req = request.into_inner();
        tracing::Span::current().record("subject_id", req.subject_id.as_str());

        if managed(&req.subject_id) {
            return self.ledger.clone().read_usage(req).await;
        }
        let usage = self
            .service
            .get_usage(&req.subject_id)
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(GetUsageResponse {
            usage: Some(ResourceUsage {
                bytes: usage.bytes,
                objects: usage.objects,
                buckets: usage.buckets,
            }),
        }))
    }

    #[instrument(
        skip(self, request), name = "grpc.set_quota",
        fields(subject_id = tracing::field::Empty)
    )]
    async fn set_quota(
        &self,
        request: Request<SetQuotaRequest>,
    ) -> Result<Response<SetQuotaResponse>, Status> {
        let req = request.into_inner();
        tracing::Span::current().record("subject_id", req.subject_id.as_str());

        if [req.bytes_limit, req.objects_limit, req.buckets_limit]
            .iter()
            .any(|n| *n < -1)
        {
            return Err(Status::invalid_argument("limit must be -1 or nonnegative"));
        }
        let quota = QuotaEntry {
            bytes_limit: req.bytes_limit,
            objects_limit: req.objects_limit,
            buckets_limit: req.buckets_limit,
        };

        self.service
            .set_quota(&req.subject_id, quota)
            .await
            .map_err(|e| match e {
                QuotaError::InvalidArgument(m) => Status::invalid_argument(m),
                other => Status::internal(other.to_string()),
            })?;

        Ok(Response::new(SetQuotaResponse { success: true }))
    }

    #[instrument(
        skip(self, request), name = "grpc.get_quota",
        fields(subject_id = tracing::field::Empty)
    )]
    async fn get_quota(
        &self,
        request: Request<GetQuotaRequest>,
    ) -> Result<Response<GetQuotaResponse>, Status> {
        let req = request.into_inner();
        tracing::Span::current().record("subject_id", req.subject_id.as_str());

        let result = if managed(&req.subject_id) {
            self.service.persisted_limit(&req.subject_id).await
        } else {
            self.service.get_quota(&req.subject_id).await
        };
        match result {
            Ok(Some(quota)) => Ok(Response::new(GetQuotaResponse {
                bytes_limit: quota.bytes_limit,
                objects_limit: quota.objects_limit,
                buckets_limit: quota.buckets_limit,
            })),
            Ok(None) => Err(Status::not_found(format!(
                "no quota set for subject: {}",
                req.subject_id
            ))),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(
        skip(self, request), name = "grpc.delete_subject",
        fields(subject_id = tracing::field::Empty)
    )]
    async fn delete_subject(
        &self,
        request: Request<DeleteSubjectRequest>,
    ) -> Result<Response<DeleteSubjectResponse>, Status> {
        let req = request.into_inner();
        tracing::Span::current().record("subject_id", req.subject_id.as_str());

        self.service
            .delete_subject(&req.subject_id)
            .await
            .map_err(|e| match e {
                QuotaError::InvalidArgument(m) => Status::invalid_argument(m),
                other => Status::internal(other.to_string()),
            })?;

        Ok(Response::new(DeleteSubjectResponse { success: true }))
    }

    #[instrument(skip(self), name = "grpc.health_check")]
    async fn health_check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let status = match self.service.health().await {
            Ok(_) => ServingStatus::Serving,
            Err(_) => ServingStatus::NotServing,
        };

        Ok(Response::new(HealthCheckResponse {
            status: status.into(),
        }))
    }
}

// ── Proto ↔ domain conversions ────────────────────────────────────────────────

fn proto_delta_to_domain(d: proto::ResourceDelta) -> ResourceDelta {
    ResourceDelta {
        bytes: d.bytes,
        objects: d.objects,
        buckets: d.buckets,
    }
}

fn deny_reason_to_proto(reason: &DenyReason) -> (DenyCode, String) {
    match reason {
        DenyReason::UserStorageExceeded { .. } => {
            (DenyCode::UserStorageExceeded, reason.human_readable())
        }
        DenyReason::BucketStorageExceeded { .. } => {
            (DenyCode::BucketStorageExceeded, reason.human_readable())
        }
        DenyReason::UserBucketLimitReached { .. } => {
            (DenyCode::UserBucketLimitReached, reason.human_readable())
        }
        DenyReason::UserObjectLimitReached { .. } => {
            (DenyCode::UserObjectLimitReached, reason.human_readable())
        }
    }
}
