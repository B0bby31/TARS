{{- define "tars.fullname" -}}
{{- .Values.fullnameOverride | default "tars-orchestrator" | trunc 52 | trimSuffix "-" -}}
{{- end -}}

{{- define "tars.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/part-of: tars
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* An image reference. Takes (list $ <image values> <default name>). */}}
{{- define "tars.image" -}}
{{- $root := index . 0 -}}
{{- $image := index . 1 -}}
{{- $repository := $image.repository | default (printf "%s/%s" $root.Values.image.registry (index . 2)) -}}
{{- printf "%s:%s" $repository ($image.tag | default $root.Values.image.tag | default $root.Chart.AppVersion) -}}
{{- end -}}

{{/* The orchestrator's Service, as pods in the cluster reach it. */}}
{{- define "tars.host" -}}
{{- printf "%s.%s.svc.%s" (include "tars.fullname" .) .Release.Namespace .Values.clusterDomain -}}
{{- end -}}

{{- define "tars.authSecret" -}}
{{- .Values.auth.existingSecret | default (printf "%s-secrets" (include "tars.fullname" .)) -}}
{{- end -}}

{{- define "tars.artifactSecret" -}}
{{- if .Values.artifacts.existingSecret -}}
{{- .Values.artifacts.existingSecret -}}
{{- else if .Values.artifacts.s3.bucket -}}
tars-artifact-store
{{- end -}}
{{- end -}}

{{- define "tars.signingKeySecret" -}}
{{- .Values.views.signingKey.existingSecret | default "tars-live-views" -}}
{{- end -}}

{{- define "tars.brainSecret" -}}
{{- if .Values.sandboxes.brainCredentials.existingSecret -}}
{{- .Values.sandboxes.brainCredentials.existingSecret -}}
{{- else if .Values.sandboxes.brainCredentials.env -}}
tars-brain-credentials
{{- end -}}
{{- end -}}

{{/* A pool with the defaults under it. Takes (list $ <pool values>); gives YAML. */}}
{{- define "tars.pool" -}}
{{- $root := index . 0 -}}
{{- mergeOverwrite (deepCopy $root.Values.sandboxes.poolDefaults) (deepCopy (index . 1 | default dict)) | toYaml -}}
{{- end -}}

{{/* The Brain image of a pool. Takes (list $ <merged pool>). */}}
{{- define "tars.brainImage" -}}
{{- $root := index . 0 -}}
{{- if eq (index . 1).harness "agy" -}}
{{- include "tars.image" (list $root $root.Values.sandboxes.images.agyBrain "agy-brain") -}}
{{- else -}}
{{- include "tars.image" (list $root $root.Values.sandboxes.images.brain "session-brain") -}}
{{- end -}}
{{- end -}}

{{/* The view kinds a pool's sandboxes serve. Takes a merged pool; gives a YAML list. */}}
{{- define "tars.poolViews" -}}
{{- $views := list -}}
{{- if and .hands.enabled .hands.views -}}
{{- if .hands.desktop }}{{ $views = append $views "vnc" }}{{ end -}}
{{- $views = append $views "terminal_pty" -}}
{{- end -}}
{{- toYaml $views -}}
{{- end -}}

{{/*
Who writes the NetworkPolicy of sandboxes: managed or unmanaged. The key
sandboxes.networkPolicy.managed of chart 0.1 is still read: true is managed,
false unmanaged.
*/}}
{{- define "tars.sandboxPolicyMode" -}}
{{- $np := .Values.sandboxes.networkPolicy -}}
{{- if not (hasKey $np "managed") -}}
{{- $np.mode -}}
{{- else if kindIs "bool" $np.managed -}}
{{- $np.managed | ternary "managed" "unmanaged" -}}
{{- else -}}
{{- fail "sandboxes.networkPolicy.managed was replaced by sandboxes.networkPolicy.mode: set mode to managed or unmanaged" -}}
{{- end -}}
{{- end -}}

{{/* The egress rule to the artifact store, in Cilium's form; empty without artifacts. */}}
{{- define "tars.artifactStoreEgress" -}}
{{- if include "tars.artifactSecret" . -}}
{{- $store := .Values.networkPolicies.artifactStore -}}
{{- if $store.podLabels }}
- toEndpoints:
    - matchLabels:
        k8s:io.kubernetes.pod.namespace: {{ $store.namespace | default .Release.Namespace }}
        {{- toYaml $store.podLabels | nindent 8 }}
{{- else }}
- toEntities:
    - world
{{- end }}
  toPorts:
    - ports:
        - port: {{ $store.port | quote }}
          protocol: TCP
{{- end -}}
{{- end -}}

{{- define "tars.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{- define "tars.validate" -}}
{{- if and (not .Values.auth.existingSecret) (or (not .Values.auth.apiToken) (not .Values.auth.databaseUrl)) -}}
{{- fail "set auth.existingSecret, or both auth.apiToken and auth.databaseUrl" -}}
{{- end -}}
{{- if eq .Values.sandboxes.namespace .Release.Namespace -}}
{{- fail "sandboxes.namespace must not be the release namespace: sandboxes are kept away from the orchestrator's Secrets" -}}
{{- end -}}
{{- if .Values.views.enabled -}}
{{- if not .Values.views.streamUrl }}{{ fail "views.enabled needs views.streamUrl" }}{{ end -}}
{{- if and (not .Values.views.signingKey.existingSecret) (not .Values.views.signingKey.privateKey) }}{{ fail "views.enabled needs views.signingKey.existingSecret or views.signingKey.privateKey" }}{{ end -}}
{{- if and (not .Values.views.existingPublicKeysConfigMap) (not .Values.views.publicKeys) }}{{ fail "views.enabled needs views.publicKeys or views.existingPublicKeysConfigMap" }}{{ end -}}
{{- end -}}
{{- $mode := include "tars.sandboxPolicyMode" . -}}
{{- if not (has $mode (list "managed" "unmanaged")) }}{{ fail (printf "sandboxes.networkPolicy.mode must be managed or unmanaged, not %q" $mode) }}{{ end -}}
{{- range $name, $profile := .Values.profiles -}}
{{- if $profile -}}
{{- if not (hasKey $.Values.sandboxes.pools $profile.pool) }}{{ fail (printf "profile %s names pool %q, which sandboxes.pools does not have" $name $profile.pool) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- range $name, $pool := .Values.sandboxes.pools -}}
{{- $p := include "tars.pool" (list $ $pool) | fromYaml -}}
{{- if not (has $p.harness (list "claude" "agy")) }}{{ fail (printf "pool %s: harness must be claude or agy" $name) }}{{ end -}}
{{- if and $p.persistence.enabled (not $p.hands.enabled) }}{{ fail (printf "pool %s: persistence needs hands" $name) }}{{ end -}}
{{- end -}}
{{- end -}}
