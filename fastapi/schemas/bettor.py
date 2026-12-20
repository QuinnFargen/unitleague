from pydantic import AliasChoices, BaseModel, Field
from typing import Optional


class BettorCreate(BaseModel):
    # Sign in with Apple identityToken (JWT); the bettor's apple_sub comes from it.
    identity_token: str
    # Apple only sends name/email to the app on the first authorization.
    apple_email: Optional[str] = None
    apple_name: Optional[str] = None

class BettorGoogleCreate(BaseModel):
    # Google Identity Services ID token (JWT); the bettor's google_sub comes from it.
    id_token: str

class BettorProfile(BaseModel):
    profile_name: Optional[str] = None
    symbol: Optional[str] = None
    color: Optional[str] = None
    # Writes the shared email column; apple_/google_email keep what the provider sent.
    # apple_email is still accepted from older app builds.
    email: Optional[str] = Field(None, validation_alias=AliasChoices("email", "apple_email"))
    favorite_team_id: Optional[int] = None

class BettorDelete(BaseModel):
    # Fresh Sign in with Apple authorizationCode from the app; exchanged for a
    # refresh token so it can be revoked, and its sub must match the bettor.
    authorization_code: Optional[str] = None
