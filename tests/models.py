"""Models shared by the tests."""
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

from odbms import (ComputedField, EmailField, IntegerField, ManyToMany, ManyToOne, Model, OneToMany, OneToOne,
                   PasswordField, StringField)


class Color(str, Enum):
    RED = 'red'
    GREEN = 'green'


class Priority(int, Enum):
    LOW = 1
    HIGH = 2


class Address(BaseModel):
    city: str
    zip: Optional[str] = None


class Person(Model):
    name: str
    email: Optional[str] = None
    age: Optional[int] = None
    score: float = 0.0
    active: bool = True
    tags: List[str] = Field(default_factory=list)
    meta: Dict[str, Any] = Field(default_factory=dict)
    address: Optional[Address] = None
    color: Optional[Color] = None
    priority: Optional[Priority] = None
    birthday: Optional[date] = None
    last_seen: Optional[datetime] = None
    balance: Optional[Decimal] = None


class Account(Model):
    """Uses odbms Field validators, which run on save()."""
    username: str = StringField(min_length=3, max_length=20, unique=True)
    email: str = EmailField(index=True)
    password: str = PasswordField(min_length=8)
    level: int = IntegerField(min_value=1, max_value=10, default=1)
    display: Optional[str] = ComputedField(lambda m: f"{m.username} <{m.email}>", field_type=str)


class Author(Model):
    name: str


class Tag(Model):
    label: str


class Article(Model):
    title: str
    author = ManyToOne('Author')
    tags = ManyToMany(Tag)
    editor = OneToOne('models.Author', cascade=True)
    reviewers = OneToMany('Author')


class Hooked(Model):
    name: str
    note: Optional[str] = None


class Plain(Model):
    __table_name__ = 'custom_plain'
    name: str


class UserProfile(Model):
    name: str
