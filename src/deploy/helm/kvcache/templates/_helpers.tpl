{{/* Common labels applied to every kvcache resource. */}}
{{- define "kvcache.labels" -}}
app.kubernetes.io/name: kvcache
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
{{- end }}

{{- define "kvcache.nodeImage" -}}
{{ .Values.image.registry }}/{{ .Values.image.node.repository }}:{{ .Values.image.node.tag }}
{{- end }}

{{- define "kvcache.cpImage" -}}
{{ .Values.image.registry }}/{{ .Values.image.cp.repository }}:{{ .Values.image.cp.tag }}
{{- end }}

{{- define "kvcache.operatorImage" -}}
{{ .Values.image.registry }}/{{ .Values.image.operator.repository }}:{{ .Values.image.operator.tag }}
{{- end }}

{{- define "kvcache.etcdEndpoints" -}}
{{- if .Values.etcd.byoEtcd -}}
{{- join "," .Values.etcd.endpoints -}}
{{- else -}}
{{- range $i, $_ := until (int .Values.etcd.replicaCount) -}}
{{- if $i -}},{{- end -}}{{ printf "%s-etcd-%d.%s-etcd:2379" $.Release.Name $i $.Release.Name -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Stops the render unless the user has chosen how node traffic is protected.
Missing keys count as "not chosen": `helm upgrade --reuse-values` keeps the
values of an older chart.
*/}}
{{- define "kvcache.checkTransport" -}}
{{- if (.Values.mtls | default dict).enabled -}}
{{- fail "mtls.enabled=true, but this chart cannot give the nodes certificates yet, so they would serve plaintext. Leave mtls.enabled=false; see \"Transport security\" in the chart README." -}}
{{- end -}}
{{- if not .Values.node.allowPlaintext -}}
{{- fail "The nodes would serve gRPC in plaintext on every network of their hosts: anyone who can reach port 7000 can read or erase any tenant's sessions. This chart cannot set up mTLS yet. Set node.allowPlaintext=true to accept this on an isolated network; see \"Transport security\" in the chart README." -}}
{{- end -}}
{{- end }}
