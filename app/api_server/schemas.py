"""Request/response models for the Phase 01 write API."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class CreateUserRequest(BaseModel):
    handle: str = Field(min_length=1, max_length=64)
    display_name: str = Field(min_length=1, max_length=128)
    password_hash: str | None = None


class UserOut(BaseModel):
    id: str
    handle: str
    display_name: str
    follower_count: int
    created_at: datetime


class FollowRequest(BaseModel):
    """No auth in Phase 01, so the acting user is passed explicitly."""

    follower_id: str


class FollowState(BaseModel):
    follower_id: str
    followee_id: str
    following: bool
    follower_count: int


class CreatePostRequest(BaseModel):
    # Phase 06: the author may come from a Bearer token instead of the body.
    author_id: str | None = None
    body: str = Field(min_length=1, max_length=5000)


class PostOut(BaseModel):
    id: str
    author_id: str
    body: str
    deleted_at: datetime | None
    created_at: datetime


class FeedAuthor(BaseModel):
    id: str
    handle: str
    display_name: str


class FeedItem(BaseModel):
    id: str
    author_id: str
    body: str
    created_at: datetime
    author: FeedAuthor


class FeedPage(BaseModel):
    items: list[FeedItem]
    next_cursor: str | None = None


class RegisterRequest(BaseModel):
    handle: str = Field(min_length=1, max_length=64)
    display_name: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=8, max_length=128)


class LoginRequest(BaseModel):
    handle: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class TokenOut(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
    user: UserOut
