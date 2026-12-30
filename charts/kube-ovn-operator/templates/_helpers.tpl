{{- define "kubeovn-operator.name" -}}
kube-ovn-operator
{{- end -}}

{{- define "kubeovn-operator.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "kubeovn-operator.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | quote }}
{{ include "kubeovn-operator.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "kubeovn-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kubeovn-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "kubeovn-operator.podLabels" -}}
{{ include "kubeovn-operator.selectorLabels" . }}
app.kubernetes.io/component: operator
{{- end -}}

{{- define "kubeovn-operator.serviceAccountName" -}}
kube-ovn-operator
{{- end -}}

{{- define "kubeovn-operator.namespace" -}}
{{- if eq .Release.Namespace "default" -}}
{{- $ns := .Values.operator.namespace -}}
{{- if or (not (kindIs "string" $ns)) (gt (len $ns) 63) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $ns)) -}}
{{- fail "operator.namespace must be a valid Kubernetes namespace" -}}
{{- end -}}
{{- $ns -}}
{{- else -}}
{{- .Release.Namespace -}}
{{- end -}}
{{- end -}}

{{- define "kubeovn-operator.image" -}}
{{- $tag := default .Chart.AppVersion .Values.operator.image.tag -}}
{{- printf "%s:%s" .Values.operator.image.repository $tag -}}
{{- end -}}
