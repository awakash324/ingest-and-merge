from fastapi import Request

from ingest_and_merge.store import MemberStore


def get_store(request: Request) -> MemberStore:
    if request.app.state.member_store is None:
        request.app.state.member_store = MemberStore.from_environment()
    return request.app.state.member_store
