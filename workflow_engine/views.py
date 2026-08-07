from typing import Any

import structlog
from django.db import transaction
from django.db.models import F
from django.utils import timezone
from drf_spectacular.utils import OpenApiResponse, extend_schema
from rest_framework import status
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from rest_framework.pagination import PageNumberPagination

from workflow_engine import redis_client
from workflow_engine.dag import DagValidationError, validate_dag
from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus
from workflow_engine.serializers import (
    WorkflowExecutionListSerializer,
    WorkflowExecutionSerializer,
    WorkflowSubmitSerializer,
)


class _WorkflowPagination(PageNumberPagination):
    page_size = 20
    page_size_query_param = "page_size"
    max_page_size = 100

logger = structlog.get_logger()


@extend_schema(tags=["workflows"])
class WorkflowSubmitView(APIView):
    @extend_schema(
        summary="List workflow executions",
        description="Returns a paginated list of workflow executions, most recent first.",
        responses={200: WorkflowExecutionListSerializer(many=True)},
    )
    def get(self, request: Request) -> Response:
        qs = WorkflowExecution.objects.order_by("-created_at")
        paginator = _WorkflowPagination()
        page = paginator.paginate_queryset(qs, request)
        return paginator.get_paginated_response(
            WorkflowExecutionListSerializer(page, many=True).data
        )

    @extend_schema(
        summary="Submit a new workflow",
        description="Validates the given DAG and creates a new workflow execution in PENDING state.",
        request=WorkflowSubmitSerializer,
        responses={
            201: OpenApiResponse(description="Workflow created"),
            400: OpenApiResponse(description="Invalid DAG or request body"),
        },
    )
    def post(self, request: Request) -> Response:
        serializer = WorkflowSubmitSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        dag_json: dict[str, Any] = serializer.validated_data["dag"]

        try:
            nodes = validate_dag(dag_json)
        except DagValidationError as exc:
            return Response({"error": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        with transaction.atomic():
            execution = WorkflowExecution.objects.create(
                name=serializer.validated_data["name"],
                dag_json=dag_json,
            )
            NodeExecution.objects.bulk_create([
                NodeExecution(
                    execution=execution,
                    node_id=node.id,
                    handler=node.handler,
                    config=node.config,
                    remaining_deps=len(node.dependencies),
                )
                for node in nodes
            ])

        logger.info("workflow_submitted", execution_id=str(execution.id))
        return Response({"execution_id": str(execution.id)}, status=status.HTTP_201_CREATED)


@extend_schema(tags=["workflows"])
class WorkflowTriggerView(APIView):
    @extend_schema(
        summary="Trigger a pending workflow",
        description="Moves a PENDING workflow to RUNNING and publishes its root nodes to the task stream.",
        request=None,
        responses={
            202: OpenApiResponse(description="Workflow triggered"),
            400: OpenApiResponse(description="Workflow not in PENDING state"),
            404: OpenApiResponse(description="Execution not found"),
        },
    )
    def post(self, request: Request, execution_id: str) -> Response:
        with transaction.atomic():
            updated = WorkflowExecution.objects.filter(
                id=execution_id,
                status=WorkflowStatus.PENDING,
            ).update(status=WorkflowStatus.RUNNING, triggered_at=timezone.now())

        if updated == 0:
            try:
                execution = WorkflowExecution.objects.get(id=execution_id)
                return Response(
                    {"error": f"Execution is {execution.status}, expected PENDING"},
                    status=status.HTTP_400_BAD_REQUEST,
                )
            except WorkflowExecution.DoesNotExist:
                return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        root_nodes = NodeExecution.objects.filter(
            execution_id=execution_id, remaining_deps=0
        )
        for node in root_nodes:
            redis_client.publish_task(
                execution_id=execution_id,
                node_id=node.node_id,
                handler=node.handler,
                config=node.config,
            )

        logger.info("workflow_triggered", execution_id=execution_id)
        return Response({"status": "triggered"}, status=status.HTTP_202_ACCEPTED)


@extend_schema(tags=["workflows"])
class WorkflowStatusView(APIView):
    @extend_schema(
        summary="Get workflow status",
        description="Returns full workflow execution details, including per-node status.",
        responses={
            200: WorkflowExecutionSerializer,
            404: OpenApiResponse(description="Execution not found"),
        },
    )
    def get(self, request: Request, execution_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.prefetch_related("nodes").get(
                id=execution_id
            )
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        return Response(WorkflowExecutionSerializer(execution).data)


@extend_schema(tags=["workflows"])
class WorkflowResultsView(APIView):
    @extend_schema(
        summary="Get workflow node results",
        description="Returns the output data of each completed node in the workflow.",
        responses={
            200: OpenApiResponse(description="Workflow results"),
            404: OpenApiResponse(description="Execution not found"),
        },
    )
    def get(self, request: Request, execution_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.get(id=execution_id)
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        nodes = NodeExecution.objects.filter(execution=execution).values(
            "node_id", "status", "output_data"
        )
        results = {n["node_id"]: n["output_data"] for n in nodes if n["output_data"] is not None}

        return Response(
            {"execution_id": execution_id, "status": execution.status, "results": results}
        )


@extend_schema(tags=["workflows"])
class WorkflowRetryView(APIView):
    @extend_schema(
        summary="Retry a failed node",
        description="Resets a FAILED node (and its descendants) to PENDING and re-publishes the task.",
        request=None,
        responses={
            202: OpenApiResponse(description="Retry triggered"),
            400: OpenApiResponse(description="Node is not in FAILED state"),
            404: OpenApiResponse(description="Execution or node not found"),
        },
    )
    def post(self, request: Request, execution_id: str, node_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.get(id=execution_id)
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        try:
            failed_node = NodeExecution.objects.get(execution=execution, node_id=node_id)
        except NodeExecution.DoesNotExist:
            return Response(
                {"error": f"Node '{node_id}' not found"}, status=status.HTTP_404_NOT_FOUND
            )

        if failed_node.status != WorkflowStatus.FAILED:
            return Response(
                {"error": f"Node '{node_id}' is {failed_node.status}, expected FAILED"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        dag_json = execution.dag_json
        descendants = _get_descendants(node_id, dag_json)
        nodes_to_reset = {node_id} | descendants

        with transaction.atomic():
            for nid in nodes_to_reset:
                node_data = next(n for n in dag_json["nodes"] if n["id"] == nid)
                deps: set[str] = set(node_data.get("dependencies", []))
                # remaining_deps = direct deps that are also being reset (others are already done)
                remaining = len(deps & nodes_to_reset)
                NodeExecution.objects.filter(execution=execution, node_id=nid).update(
                    status=WorkflowStatus.PENDING,
                    output_data=None,
                    error_message=None,
                    started_at=None,
                    completed_at=None,
                    remaining_deps=remaining,
                    attempt_count=F("attempt_count") + 1,
                )
            WorkflowExecution.objects.filter(id=execution_id).update(
                status=WorkflowStatus.RUNNING
            )

        redis_client.publish_task(
            execution_id=execution_id,
            node_id=node_id,
            handler=failed_node.handler,
            config=failed_node.config,
        )

        logger.info(
            "workflow_retry_triggered",
            execution_id=execution_id,
            node_id=node_id,
        )
        return Response(
            {"status": "retry_triggered", "nodes_reset": list(nodes_to_reset)},
            status=status.HTTP_202_ACCEPTED,
        )


@extend_schema(tags=["health"])
class HealthView(APIView):
    @extend_schema(
        summary="Health check",
        description="Checks connectivity to Postgres and Redis.",
        responses={
            200: OpenApiResponse(description="All systems operational"),
            503: OpenApiResponse(description="One or more dependencies are unavailable"),
        },
    )
    def get(self, request: Request) -> Response:
        db_status = "ok"
        redis_status = "ok"

        try:
            from django.db import connection
            connection.ensure_connection()
        except Exception:
            db_status = "error"

        try:
            redis_client.get_redis().ping()
        except Exception:
            redis_status = "error"

        overall = "ok" if db_status == "ok" and redis_status == "ok" else "error"
        http_code = (
            status.HTTP_200_OK if overall == "ok" else status.HTTP_503_SERVICE_UNAVAILABLE
        )
        return Response(
            {"status": overall, "postgres": db_status, "redis": redis_status},
            status=http_code,
        )


def _get_descendants(node_id: str, dag_json: dict[str, Any]) -> set[str]:
    """Forward DFS to collect all descendants of node_id."""
    children_map: dict[str, list[str]] = {}
    for node in dag_json["nodes"]:
        for dep in node.get("dependencies", []):
            children_map.setdefault(dep, []).append(node["id"])

    result: set[str] = set()
    stack = list(children_map.get(node_id, []))
    while stack:
        child = stack.pop()
        if child not in result:
            result.add(child)
            stack.extend(children_map.get(child, []))
    return result
