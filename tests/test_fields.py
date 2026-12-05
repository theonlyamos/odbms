"""Field validators (no database needed)."""
from datetime import datetime
from decimal import Decimal
from enum import Enum

import pytest
from bson import ObjectId

from odbms import (BooleanField, ComputedField, DateTimeField, DecimalField, EmailField, EnumField, Field, FloatField,
                   IDField, IntegerField, IPAddressField, JSONField, ListField, PasswordField, PhoneField, StringField,
                   URLField)
from odbms.validators import validate_email


class Color(Enum):
    RED = 'red'
    BLUE = 'blue'


def test_base_field_required_default_and_coercion():
    with pytest.raises(ValueError, match='required'):
        Field(int).validate(None)
    assert Field(int, required=False).validate(None) is None
    assert Field(int, default=7).validate(None) == 7
    assert Field(int).validate('5') == 5
    with pytest.raises(ValueError):
        Field(int).validate('five')


def test_custom_validators_can_clean_or_reject():
    def strip(v):
        return v.strip()

    def no_admin(v):
        if v == 'admin':
            raise ValueError('reserved')
        return True

    field = StringField(validators=[strip, no_admin])
    assert field.validate('  bob ') == 'bob'
    with pytest.raises(ValueError, match='reserved'):
        field.validate(' admin ')


def test_validator_lists_are_not_shared():
    a, b = EmailField(), StringField()
    assert len(b.validators) == 0 and len(a.validators) == 1


def test_string_field():
    f = StringField(min_length=2, max_length=4)
    assert f.validate('abc') == 'abc'
    assert f.validate(123) == '123'
    for bad in ('a', 'abcde'):
        with pytest.raises(ValueError):
            f.validate(bad)


def test_integer_field():
    f = IntegerField(min_value=0, max_value=10)
    assert f.validate(5) == 5 and f.validate('7') == 7 and f.validate(3.0) == 3
    for bad in (-1, 11, 'x', True, 2.5):
        with pytest.raises(ValueError):
            f.validate(bad)


def test_float_field_returns_value():
    f = FloatField(min_value=0.0, max_value=100.0, precision=2)
    assert f.validate(3.14159) == 3.14
    assert f.validate('2.5') == 2.5
    assert f.validate(Decimal('1.234')) == 1.23
    assert FloatField(required=False).validate(None) is None
    for bad in (-1, 101, 'abc', [1], True):
        with pytest.raises(ValueError):
            f.validate(bad)


def test_decimal_field():
    f = DecimalField(precision=5, scale=2, min_value=Decimal('0'))
    assert f.validate('123.45') == Decimal('123.45')
    assert f.validate(1.1) == Decimal('1.1')
    for bad in ('1.234', '1234.5', '-1', 'NaN', 'x'):
        with pytest.raises(ValueError):
            f.validate(bad)


def test_boolean_field():
    f = BooleanField()
    assert f.validate(True) is True and f.validate('yes') is True and f.validate('0') is False
    with pytest.raises(ValueError):
        f.validate('maybe')


def test_datetime_field():
    assert DateTimeField().validate('2024-01-02T03:04:05') == datetime(2024, 1, 2, 3, 4, 5)
    assert isinstance(DateTimeField(auto_now=True).validate(datetime(2000, 1, 1)), datetime)
    assert DateTimeField(auto_now_add=True).validate(None) is not None
    assert DateTimeField(auto_now_add=True).validate(datetime(2000, 1, 1)) == datetime(2000, 1, 1)
    with pytest.raises(ValueError):
        DateTimeField().validate('not a date')


@pytest.mark.parametrize('email', ['a@b.co', 'first.last+tag@sub.example.org'])
def test_email_field_accepts(email):
    assert EmailField().validate(email) == email
    assert validate_email(email) is True


@pytest.mark.parametrize('email', ['plain', 'a@b', 'a@@b.com', 'a..b@c.com', 'a@-b.com', 'x' * 65 + '@b.com'])
def test_email_field_rejects(email):
    with pytest.raises(ValueError):
        EmailField().validate(email)
    with pytest.raises(TypeError):
        validate_email(email)


def test_url_field():
    assert URLField().validate('https://example.com/x?y=1') == 'https://example.com/x?y=1'
    for bad in ('example.com', 'ftp://example.com', 'http://'):
        with pytest.raises(ValueError):
            URLField().validate(bad)
    assert URLField(schemes=['ftp']).validate('ftp://example.com') == 'ftp://example.com'


def test_phone_field():
    assert PhoneField().validate('+233 (24) 123-4567') == '+233241234567'
    assert PhoneField().validate('0241234567') == '0241234567'
    with pytest.raises(ValueError):
        PhoneField().validate('12345')


def test_json_field():
    f = JSONField(schema={'name': str, 'meta': {'age': int}})
    assert f.validate('{"name": "a", "meta": {"age": 1}}') == {'name': 'a', 'meta': {'age': 1}}
    for bad in ('{bad json', {'name': 'a'}, {'name': 'a', 'meta': {'age': 'x'}}, {'name': 'a', 'meta': 1}, [1]):
        with pytest.raises(ValueError):
            f.validate(bad)


def test_enum_field():
    f = EnumField(Color)
    assert f.validate('red') is Color.RED
    assert f.validate('BLUE') is Color.BLUE
    assert f.validate(Color.RED) is Color.RED
    with pytest.raises(ValueError):
        f.validate('green')


def test_list_field():
    f = ListField(IntegerField(min_value=0), min_length=1, max_length=3)
    assert f.validate(['1', 2]) == [1, 2]
    for bad in ([], [1, 2, 3, 4], [-1], 'abc'):
        with pytest.raises(ValueError):
            f.validate(bad)
    assert ListField().validate([1, 'a']) == [1, 'a']


def test_password_field():
    assert PasswordField().validate('Str0ng!pass') == 'Str0ng!pass'
    for bad in ('Sh0rt!', 'nouppercase1!', 'NOLOWERCASE1!', 'NoDigits!!', 'NoSpecial123'):
        with pytest.raises(ValueError):
            PasswordField().validate(bad)
    assert PasswordField(require_special=False).validate('NoSpecial123') == 'NoSpecial123'


def test_ip_address_field():
    assert IPAddressField().validate('10.0.0.1') == '10.0.0.1'
    assert IPAddressField(version=6).validate('::1') == '::1'
    for field, bad in ((IPAddressField(version=4), '::1'), (IPAddressField(version=6), '10.0.0.1'),
                       (IPAddressField(), '999.1.1.1')):
        with pytest.raises(ValueError):
            field.validate(bad)


def test_id_field():
    oid = ObjectId()
    f = IDField()
    assert f.validate(oid) == str(oid)
    assert f.unique and f.index
    assert IDField(default_factory=lambda: 'generated').validate(None) == 'generated'
    with pytest.raises(ValueError):
        f.validate(None)


def test_computed_field():
    f = ComputedField(lambda obj: obj['a'] * 2, field_type=int)
    assert f.compute({'a': 21}) == 42
    assert f.required is False
