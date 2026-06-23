import uuid
from datetime import datetime
from typing import List, Optional, Dict
from pydantic import BaseModel, Field

class BaseSchema(BaseModel):
    """
    Base schema configuration to enable ORM attribute mapping in Pydantic v2.
    Allows FastAPI to directly convert SQLAlchemy objects into JSON.
    """
    model_config = {
        "from_attributes": True,
        "populate_by_name": True
    }

# 1. Job Upload Endpoint Schema
class JobUploadResponse(BaseSchema):
    job_id: uuid.UUID
    filename: str
    status: str
    message: str

# 2. Job Status Polling Schemas
class JobSummaryStats(BaseSchema):
    total_spend_inr: float
    total_spend_usd: float
    anomaly_count: int
    risk_level: str

class JobStatusResponse(BaseSchema):
    job_id: uuid.UUID = Field(..., validation_alias="id", serialization_alias="job_id")
    status: str
    row_count_raw: int
    row_count_clean: int
    created_at: datetime
    completed_at: Optional[datetime] = None
    summary_stats: Optional[JobSummaryStats] = None

# 3. Job Results Endpoint Schemas
class NarrativeSummarySchema(BaseSchema):
    total_spend_by_currency: Dict[str, float]
    top_merchants: List[str]
    anomaly_count: int
    narrative: str
    risk_level: str

class AnomalyDetailResponse(BaseSchema):
    txn_id: str
    date: datetime
    merchant: str
    amount: float
    currency: str
    account_id: str
    reason: Optional[str] = Field(..., alias="anomaly_reason")

class TransactionDetailResponse(BaseSchema):
    txn_id: str
    date: datetime
    merchant: str
    amount: float
    currency: str
    status: str
    category: str
    account_id: str
    is_anomaly: bool
    notes: Optional[str] = None
    llm_classified: bool

    @classmethod
    def model_validate(cls, obj, **kwargs):
        """
        Custom validator override to map ORM attributes into expected schema fields.
        - Translates boolean state from the presence of `llm_category`.
        """
        # If model mapping, check attribute presence
        llm_cat = getattr(obj, "llm_category", None)
        has_llm_classified = llm_cat is not None and str(llm_cat).strip() != ""
        
        # Build validated dict
        data = {
            "txn_id": getattr(obj, "txn_id"),
            "date": getattr(obj, "date"),
            "merchant": getattr(obj, "merchant"),
            "amount": float(getattr(obj, "amount")),
            "currency": getattr(obj, "currency"),
            "status": getattr(obj, "status"),
            "category": getattr(obj, "category"),
            "account_id": getattr(obj, "account_id"),
            "is_anomaly": getattr(obj, "is_anomaly"),
            "notes": getattr(obj, "notes"),
            "llm_classified": has_llm_classified
        }
        return cls(**data)

class JobResultsResponse(BaseSchema):
    job_id: uuid.UUID
    filename: str
    narrative_summary: Optional[NarrativeSummarySchema] = None
    category_breakdown: Dict[str, float]
    anomalies: List[AnomalyDetailResponse]
    cleaned_transactions: List[TransactionDetailResponse]

# 4. Job History List Schema
class JobListItem(BaseSchema):
    job_id: uuid.UUID = Field(..., validation_alias="id", serialization_alias="job_id")
    filename: str
    status: str
    row_count_raw: int
    created_at: datetime
