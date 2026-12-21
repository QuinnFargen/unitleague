from pydantic import BaseModel
from typing import List, Optional


class SyndicateCreate(BaseModel):
    bettor_id: int
    name: str
    description: Optional[str] = None
    is_public: Optional[bool] = False
    password: Optional[str] = None
    max_runner: Optional[int] = None
    start_units: Optional[int] = None
    config: Optional[dict] = None
    syndicate_type: Optional[str] = None
    league_id: int
    symbol: Optional[str] = None
    color: Optional[str] = None

class RunnerCreate(BaseModel):
    bettor_id: int
    password: Optional[str] = None

class SyndicateStart(BaseModel):
    bettor_id: int
    paid_count: int = 0  # runners the admin is paying for

class SyndicateUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    symbol: Optional[str] = None
    color: Optional[str] = None
    config: Optional[dict] = None
    max_runner: Optional[int] = None
    start_units: Optional[int] = None

class RunnerOrder(BaseModel):
    bettor_id: int
    syndicate_ids: List[int]  # visible syndicates in display order; the bettor's others become hidden

class RunnerProfile(BaseModel):
    profile_name: Optional[str] = None
    symbol: Optional[str] = None
    color: Optional[str] = None
