from unittest.mock import Mock


def mock_member(parent: Mock, name: str) -> Mock:
    member = getattr(parent, name, None)
    assert isinstance(member, Mock), f"{name} is not a mock"
    return member
