from django.urls import path
from drf_spectacular.views import (
    SpectacularAPIView,
    SpectacularRedocView,
    SpectacularSwaggerView,
)

from workflow_engine.views import (
    HealthView,
    WorkflowResultsView,
    WorkflowRetryView,
    WorkflowStatusView,
    WorkflowSubmitView,
    WorkflowTriggerView,
)

urlpatterns = [
    path("workflows", WorkflowSubmitView.as_view(), name="workflow-submit"),
    path("workflows/trigger/<str:execution_id>", WorkflowTriggerView.as_view(), name="workflow-trigger"),
    path("workflows/<str:execution_id>", WorkflowStatusView.as_view(), name="workflow-status"),
    path("workflows/<str:execution_id>/results", WorkflowResultsView.as_view(), name="workflow-results"),
    path("workflows/<str:execution_id>/retry/<str:node_id>", WorkflowRetryView.as_view(), name="workflow-retry"),
    path("health", HealthView.as_view(), name="health"),
    # OpenAPI / Swagger docs
    path("api/schema", SpectacularAPIView.as_view(), name="schema"),
    path("api/docs", SpectacularSwaggerView.as_view(url_name="schema"), name="swagger-ui"),
    path("api/redoc", SpectacularRedocView.as_view(url_name="schema"), name="redoc"),
]
