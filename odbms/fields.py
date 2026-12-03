"""Optional field declarations with save-time validation.

Use them as defaults on annotated model attributes: `email: str = EmailField()`.
Model.save() runs every declared field's validate(); unique/index flags become indexes
in Model.create_table(). Relationship fields (OneToOne, ManyToOne, OneToMany, ManyToMany)
are declared without an annotation: `author = ManyToOne('User')`.
"""
import ipaddress
import json as json_lib
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Callable, List, Optional, Type
from urllib.parse import urlparse

from bson import ObjectId


class Field:
    """Base field: type coercion, required check and custom validators."""

    def __init__(self, field_type: Type = object,
                 required: bool = True,
                 default: Any = None,
                 unique: bool = False,
                 index: bool = False,
                 validators: Optional[List[Callable[[Any], Any]]] = None,
                 computed: Optional[Callable] = None):
        self.field_type = field_type
        self.required = required
        self.default = default
        self.unique = unique
        self.index = index
        self.validators = list(validators or [])
        self.computed = computed
        self.name: Optional[str] = None  # set by ModelMetaclass

    def validate(self, value: Any) -> Any:
        """Return the validated (possibly converted) value or raise ValueError."""
        if value is None:
            if self.default is not None:
                return self.default
            if self.required:
                raise ValueError("Field is required")
            return None
        if not isinstance(value, self.field_type):
            try:
                value = self.field_type(value)
            except (ValueError, TypeError, InvalidOperation):
                raise ValueError(f"Expected {self.field_type.__name__}, got {type(value).__name__}")
        return self.run_validators(value)

    def run_validators(self, value: Any) -> Any:
        for validator in self.validators:
            result = validator(value)
            # Validators may return a cleaned value, or True/None to accept the value unchanged.
            if result is not None and result is not True:
                value = result
        return value

    def compute(self, instance: Any) -> Any:
        return self.computed(instance) if self.computed else None


class StringField(Field):
    def __init__(self, min_length: Optional[int] = None, max_length: Optional[int] = None, **kwargs):
        super().__init__(field_type=str, **kwargs)
        self.min_length = min_length
        self.max_length = max_length

    def validate(self, value: Any) -> Optional[str]:
        if value is None:
            return super().validate(value)
        value = value if isinstance(value, str) else str(value)
        if self.min_length is not None and len(value) < self.min_length:
            raise ValueError(f"String length must be at least {self.min_length}")
        if self.max_length is not None and len(value) > self.max_length:
            raise ValueError(f"String length must be at most {self.max_length}")
        return self.run_validators(value)


class IntegerField(Field):
    def __init__(self, min_value: Optional[int] = None, max_value: Optional[int] = None, **kwargs):
        super().__init__(field_type=int, **kwargs)
        self.min_value = min_value
        self.max_value = max_value

    def validate(self, value: Any) -> Optional[int]:
        if isinstance(value, bool) or (isinstance(value, float) and not value.is_integer()):
            raise ValueError(f"Expected int, got {type(value).__name__}")
        value = super().validate(value)
        if value is None:
            return value
        if self.min_value is not None and value < self.min_value:
            raise ValueError(f"Value must be at least {self.min_value}")
        if self.max_value is not None and value > self.max_value:
            raise ValueError(f"Value must be at most {self.max_value}")
        return value


class FloatField(Field):
    def __init__(self, min_value: Optional[float] = None, max_value: Optional[float] = None,
                 precision: Optional[int] = None, **kwargs):
        super().__init__(field_type=float, **kwargs)
        self.min_value = min_value
        self.max_value = max_value
        self.precision = precision

    def validate(self, value: Any) -> Optional[float]:
        if isinstance(value, bool):
            raise ValueError("Expected float, got bool")
        if value is not None and not isinstance(value, (int, float, Decimal, str)):
            raise ValueError(f"Value '{value}' cannot be converted to float")
        try:
            value = super().validate(value)
        except ValueError:
            if value is None:
                raise
            raise ValueError(f"Value '{value}' cannot be converted to float")
        if value is None:
            return value
        if self.min_value is not None and value < self.min_value:
            raise ValueError(f"Value {value} is less than minimum allowed value {self.min_value}")
        if self.max_value is not None and value > self.max_value:
            raise ValueError(f"Value {value} is greater than maximum allowed value {self.max_value}")
        return round(value, self.precision) if self.precision is not None else value


class DecimalField(Field):
    """Decimal with a maximum number of digits (precision) and decimal places (scale)."""

    def __init__(self, precision: int = 10, scale: int = 2,
                 min_value: Optional[Decimal] = None, max_value: Optional[Decimal] = None, **kwargs):
        super().__init__(field_type=Decimal, **kwargs)
        self.precision = precision
        self.scale = scale
        self.min_value = min_value
        self.max_value = max_value

    def validate(self, value: Any) -> Optional[Decimal]:
        if isinstance(value, float):
            value = str(value)  # avoid binary float noise: Decimal(0.1) != Decimal('0.1')
        value = super().validate(value)
        if value is None:
            return value
        if not value.is_finite():
            raise ValueError("Decimal value must be finite")
        if self.min_value is not None and value < self.min_value:
            raise ValueError(f"Value must be at least {self.min_value}")
        if self.max_value is not None and value > self.max_value:
            raise ValueError(f"Value must be at most {self.max_value}")
        _, digits, exponent = value.as_tuple()
        if max(0, -exponent) > self.scale:
            raise ValueError(f"Maximum {self.scale} decimal places allowed")
        if any(digits) and len(digits) + exponent > self.precision - self.scale:
            raise ValueError(f"Maximum total precision is {self.precision}")
        return value


class BooleanField(Field):
    def __init__(self, **kwargs):
        super().__init__(field_type=bool, **kwargs)

    def validate(self, value: Any) -> Optional[bool]:
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ('true', '1', 'yes', 'on'):
                value = True
            elif lowered in ('false', '0', 'no', 'off'):
                value = False
            else:
                raise ValueError(f"Invalid boolean value: {value!r}")
        return super().validate(value)


class DateTimeField(Field):
    def __init__(self, auto_now: bool = False, auto_now_add: bool = False, **kwargs):
        super().__init__(field_type=datetime, **kwargs)
        self.auto_now = auto_now
        self.auto_now_add = auto_now_add

    def validate(self, value: Any) -> Optional[datetime]:
        if self.auto_now or (self.auto_now_add and value is None):
            return datetime.now()
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value.replace('Z', '+00:00'))
            except ValueError:
                raise ValueError(f"Invalid datetime: {value!r}")
        return super().validate(value)


class EmailField(StringField):
    """Email address with a pragmatic format check."""

    _pattern = re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.validators.insert(0, self.validate_email)

    @classmethod
    def validate_email(cls, value: str) -> str:
        if len(value) > 254:  # RFC 5321
            raise ValueError("Email is too long. Maximum length is 254 characters")
        if not cls._pattern.match(value):
            raise ValueError("Invalid email format. Must be in format: user@domain.tld")
        local_part, domain = value.rsplit('@', 1)
        if len(local_part) > 64:
            raise ValueError("Local part of email is too long. Maximum length is 64 characters")
        if domain.startswith('-') or domain.endswith('-') or domain.startswith('.'):
            raise ValueError("Domain cannot start or end with a hyphen")
        if '..' in value:
            raise ValueError("Email cannot contain consecutive dots")
        return value


class URLField(StringField):
    def __init__(self, schemes: Optional[List[str]] = None, **kwargs):
        super().__init__(**kwargs)
        self.schemes = schemes or ['http', 'https']
        self.validators.insert(0, self.validate_url)

    def validate_url(self, value: str) -> str:
        result = urlparse(value)
        if not result.scheme or not result.netloc:
            raise ValueError("Invalid URL format")
        if self.schemes and result.scheme not in self.schemes:
            raise ValueError(f"URL scheme must be one of: {', '.join(self.schemes)}")
        return value


class PhoneField(StringField):
    """Phone number; stored as digits with an optional leading '+'."""

    def __init__(self, pattern: Optional[str] = None, **kwargs):
        super().__init__(**kwargs)
        self.pattern = pattern or r'^\+?\d{9,15}$'
        self.validators.insert(0, self.validate_phone)

    def validate_phone(self, value: str) -> str:
        cleaned = ('+' if value.strip().startswith('+') else '') + ''.join(filter(str.isdigit, value))
        if not re.match(self.pattern, cleaned):
            raise ValueError("Invalid phone number format")
        return cleaned


class JSONField(Field):
    """Dict value, optionally checked against {key: type or nested schema}."""

    def __init__(self, schema: Optional[dict] = None, **kwargs):
        super().__init__(field_type=dict, **kwargs)
        self.schema = schema

    def validate(self, value: Any) -> Optional[dict]:
        if isinstance(value, str):
            try:
                value = json_lib.loads(value)
            except json_lib.JSONDecodeError:
                raise ValueError("Invalid JSON format")
        if value is not None and not isinstance(value, dict):
            raise ValueError(f"Expected a JSON object, got {type(value).__name__}")
        value = super().validate(value)
        if value is not None and self.schema:
            self._validate_schema(value, self.schema)
        return value

    def _validate_schema(self, value: dict, schema: dict, path: str = '') -> None:
        for key, expected in schema.items():
            if key not in value:
                raise ValueError(f"Missing required field: {path + key}")
            if isinstance(expected, dict):
                if not isinstance(value[key], dict):
                    raise ValueError(f"Expected object at {path + key}")
                self._validate_schema(value[key], expected, f"{path}{key}.")
            elif not isinstance(value[key], expected):
                raise ValueError(f"Invalid type for {path + key}: expected {expected.__name__}")


class EnumField(Field):
    def __init__(self, enum_class: Type[Enum], **kwargs):
        super().__init__(field_type=enum_class, **kwargs)
        self.enum_class = enum_class

    def validate(self, value: Any) -> Optional[Enum]:
        if value is not None and not isinstance(value, self.enum_class):
            try:
                value = self.enum_class(value)
            except ValueError:
                try:
                    value = self.enum_class[value]
                except (KeyError, TypeError):
                    names = ', '.join(e.name for e in self.enum_class)
                    raise ValueError(f"Invalid enum value. Must be one of: {names}")
        return super().validate(value)


class ListField(Field):
    """List whose items are validated by item_field."""

    def __init__(self, item_field: Optional[Field] = None, min_length: Optional[int] = None,
                 max_length: Optional[int] = None, **kwargs):
        super().__init__(field_type=list, **kwargs)
        self.item_field = item_field
        self.min_length = min_length
        self.max_length = max_length

    def validate(self, value: Any) -> Optional[list]:
        if isinstance(value, (str, bytes, dict)):
            raise ValueError(f"Expected list, got {type(value).__name__}")
        value = super().validate(value)
        if value is None:
            return value
        if self.min_length is not None and len(value) < self.min_length:
            raise ValueError(f"List must have at least {self.min_length} items")
        if self.max_length is not None and len(value) > self.max_length:
            raise ValueError(f"List must have at most {self.max_length} items")
        return [self.item_field.validate(item) for item in value] if self.item_field else value


class PasswordField(StringField):
    """Password strength check. It does not hash; hash before saving (e.g. in a before_save hook)."""

    def __init__(self, min_length: int = 8, require_upper: bool = True,
                 require_lower: bool = True, require_digit: bool = True,
                 require_special: bool = True, **kwargs):
        super().__init__(min_length=min_length, **kwargs)
        self.require_upper = require_upper
        self.require_lower = require_lower
        self.require_digit = require_digit
        self.require_special = require_special
        self.validators.insert(0, self.validate_password)

    def validate_password(self, value: str) -> str:
        if self.require_upper and not any(c.isupper() for c in value):
            raise ValueError("Password must contain at least one uppercase letter")
        if self.require_lower and not any(c.islower() for c in value):
            raise ValueError("Password must contain at least one lowercase letter")
        if self.require_digit and not any(c.isdigit() for c in value):
            raise ValueError("Password must contain at least one digit")
        if self.require_special and not any(not c.isalnum() for c in value):
            raise ValueError("Password must contain at least one special character")
        return value


class IPAddressField(StringField):
    def __init__(self, version: Optional[int] = None, **kwargs):
        super().__init__(**kwargs)
        self.version = version
        self.validators.insert(0, self.validate_ip)

    def validate_ip(self, value: str) -> str:
        try:
            if self.version == 4:
                ipaddress.IPv4Address(value)
            elif self.version == 6:
                ipaddress.IPv6Address(value)
            else:
                ipaddress.ip_address(value)
        except ValueError:
            raise ValueError(f"Invalid IP{'v' + str(self.version) if self.version else ''} address")
        return value


class IDField(StringField):
    """String id (accepts ObjectIds); unique and indexed."""

    def __init__(self, default_factory: Optional[Callable[[], Any]] = None, **kwargs):
        kwargs.setdefault('required', True)
        kwargs['unique'] = True
        kwargs['index'] = True
        super().__init__(**kwargs)
        self.default_factory = default_factory

    def validate(self, value: Any) -> Optional[str]:
        if value is None and self.default_factory:
            value = self.default_factory()
        if isinstance(value, ObjectId):
            value = str(value)
        return super().validate(value)


class ComputedField(Field):
    """Value computed from the instance on every save: `full_name: str = ComputedField(lambda m: ...)`."""

    def __init__(self, compute_func: Callable, field_type: Type = object, **kwargs):
        kwargs['required'] = False
        super().__init__(field_type=field_type, computed=compute_func, **kwargs)


class RelationshipField(Field):
    """Base for relationships. model is a Model class, its name, or 'module.ClassName'."""

    def __init__(self, model: Any, backref: Optional[str] = None, cascade: bool = False, lazy: bool = True, **kwargs):
        kwargs.setdefault('required', False)
        super().__init__(field_type=object, **kwargs)
        self.model = model
        self.backref = backref
        self.cascade = cascade
        self.lazy = lazy


class OneToOne(RelationshipField):
    """Stores the related id in <name>_id (unique)."""

    def __init__(self, model: Any, **kwargs):
        kwargs.setdefault('unique', True)
        super().__init__(model, **kwargs)


class ManyToOne(RelationshipField):
    """Stores the related id in <name>_id."""


class OneToMany(RelationshipField):
    """Stores the related ids in <name>_ids."""


class ManyToMany(RelationshipField):
    """Stores the related ids in <name>_ids."""

    def __init__(self, model: Any, through: Optional[str] = None, **kwargs):
        super().__init__(model, **kwargs)
        self.through = through
