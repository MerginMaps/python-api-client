"""Offline tests for collaborator and workspace selectors."""

import io
import json
from unittest.mock import Mock

import pytest

from ..client import MerginClient
from ..common import ClientError


def body(value):
    return io.StringIO(json.dumps(value))


@pytest.fixture
def client():
    client = object.__new__(MerginClient)
    client.check_collaborators_members_support = Mock()
    client.project_info = Mock(return_value={"id": "project-id"})
    client.workspaces_list = Mock(return_value=[{"id": 7, "name": "survey"}])
    client.get = Mock()
    client.post = Mock(return_value=body({"id": 12}))
    client.patch = Mock(return_value=body({"id": 12}))
    client.delete = Mock()
    return client


@pytest.mark.parametrize("project", ["project-id", "survey/coast"])
def test_list_and_add_project_collaborators(client, project):
    client.get.return_value = body([{"id": 12}])
    assert client.list_project_collaborators(project) == [{"id": 12}]
    client.get.assert_called_once_with("v2/projects/project-id/collaborators")
    assert client.add_project_collaborator(project, "person@example.test", "reader") == {"id": 12}
    assert client.post.call_args.args[:2] == (
        "v2/projects/project-id/collaborators",
        {"role": "reader", "user": "person@example.test"},
    )
    if "/" in project:
        assert client.project_info.call_count == 2
    else:
        client.project_info.assert_not_called()


@pytest.mark.parametrize("user", [12, "person@example.test"])
def test_update_and_remove_project_collaborators(client, user):
    client.get.side_effect = [
        body([{"id": 12, "email": "person@example.test"}]),
        body([{"id": 12, "email": "person@example.test"}]),
    ]
    assert client.update_project_collaborator("survey/coast", user, "reader") == {"id": 12}
    client.remove_project_collaborator("survey/coast", user)
    assert client.patch.call_args.args[:2] == ("v2/projects/project-id/collaborators/12", {"role": "reader"})
    client.delete.assert_called_once_with("v2/projects/project-id/collaborators/12")
    assert client.get.call_count == (2 if isinstance(user, str) else 0)


@pytest.mark.parametrize("matches", [[], [{"id": 1}, {"id": 2}]])
def test_invalid_email_selector_never_mutates(client, matches):
    client.get.side_effect = lambda *args: body([dict(row, email="person@example.test") for row in matches])
    with pytest.raises(ClientError, match="exactly one"):
        client.update_project_collaborator("survey/coast", "person@example.test", "reader")
    with pytest.raises(ClientError, match="exactly one"):
        client.remove_project_collaborator("survey/coast", "person@example.test")
    client.patch.assert_not_called()
    client.delete.assert_not_called()


@pytest.mark.parametrize("workspace", [7, "survey"])
def test_workspace_operations(client, workspace):
    client.get.side_effect = [body({"id": 12}), body([{"id": 12}])]
    assert client.get_workspace_member(workspace, 12) == {"id": 12}
    assert client.list_workspace_members(workspace) == [{"id": 12}]
    assert client.update_workspace_member(workspace, 12, "reader") == {"id": 12}
    client.remove_workspace_member(workspace, 12)
    assert [c.args[0] for c in client.get.call_args_list] == ["v2/workspaces/7/members/12", "v2/workspaces/7/members"]
    assert client.patch.call_args.args[0] == "v2/workspaces/7/members/12"
    client.delete.assert_called_once_with("v2/workspaces/7/members/12")
    assert client.workspaces_list.call_count == (4 if isinstance(workspace, str) else 0)


@pytest.mark.parametrize("workspaces", [[], [{"id": 1, "name": "survey"}, {"id": 2, "name": "survey"}]])
def test_invalid_workspace_selector_never_mutates(client, workspaces):
    client.workspaces_list.return_value = workspaces
    with pytest.raises(ClientError, match="exactly one"):
        client.remove_workspace_member("survey", 12)
    client.delete.assert_not_called()
