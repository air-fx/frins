from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class Vertex:
    id: str
    node_type: str
    entity_id: str
    normalized_key: str | None = None
    attributes: dict[str, str] = field(default_factory=dict)
    risk_score: float = 0.0
    last_updated: datetime = field(default_factory=datetime.now)


@dataclass
class Edge:
    src: str
    dst: str
    relationship: str
    weight: float = 1.0
    first_seen: datetime = field(default_factory=datetime.now)
    last_seen: datetime = field(default_factory=datetime.now)
    occurrence_count: int = 1
    evidence: list[str] = field(default_factory=list)
    is_current: bool = True


@dataclass
class FraudComponent:
    component_id: str
    account_count: int
    shared_payment_count: int
    shared_email_count: int
    shared_address_count: int
    shared_vehicle_count: int
    unique_contacts: int
    account_to_contact_ratio: float
    latest_activity: datetime | None
    suspicion_score: float


@dataclass
class AccountRiskScore:
    account_id: str
    component_id: str
    payment_edges: int
    contact_edges: int
    vehicle_edges: int
    unique_shared_entities: int
    latest_connection: datetime | None
    account_risk_score: float
