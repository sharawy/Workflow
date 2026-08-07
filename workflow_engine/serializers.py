from rest_framework import serializers

from workflow_engine.models import NodeExecution, WorkflowExecution


class NodeExecutionSerializer(serializers.ModelSerializer):
    class Meta:
        model = NodeExecution
        fields = [
            "node_id",
            "handler",
            "status",
            "remaining_deps",
            "attempt_count",
            "started_at",
            "completed_at",
            "error_message",
        ]


class WorkflowExecutionSerializer(serializers.ModelSerializer):
    nodes = NodeExecutionSerializer(many=True, read_only=True)

    class Meta:
        model = WorkflowExecution
        fields = ["id", "name", "status", "created_at", "triggered_at", "completed_at", "nodes"]


class WorkflowExecutionListSerializer(serializers.ModelSerializer):
    """Lightweight serializer for list view — no node details."""
    class Meta:
        model = WorkflowExecution
        fields = ["id", "name", "status", "created_at", "triggered_at", "completed_at"]


class WorkflowSubmitSerializer(serializers.Serializer):
    name = serializers.CharField(max_length=255)
    dag = serializers.DictField()
