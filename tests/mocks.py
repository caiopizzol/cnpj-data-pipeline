from unittest.mock import NonCallableMock


def mock_member(parent: NonCallableMock, name: str) -> NonCallableMock:
    assert name in dir(parent), f"{name} is absent from the mock specification"
    member = getattr(parent, name, None)
    assert isinstance(member, NonCallableMock), f"{name} is not a mock"
    return member
