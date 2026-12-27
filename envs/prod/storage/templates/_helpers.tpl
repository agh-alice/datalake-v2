{{/* datalake-storage chart helpers — intentionally minimal */}}

{{- /* The ObjectStore a Cluster uses now (templates/db-backups.yaml). */}}
{{- define "datalake.backup.store" -}}
{{- if .backup.directory }}backup-{{ .backup.directory }}{{ else }}backup-off-{{ .name }}{{ end }}
{{- end }}

{{- /*
Each database writes to backups.<database>.bucket, or to backups.bucket when that is empty; a closed directory lies
where its entry says (`bucket`), or in backups.bucket. Argument: the dict of datalake.backup.plugins, `bucket` being
backups.bucket. A restore from another bucket than the database writes to needs an ObjectStore of its own.
*/}}
{{- define "datalake.backup.bucket" -}}{{ .backup.bucket | default .bucket }}{{- end }}
{{- define "datalake.backup.sourceBucket" -}}
{{- $found := .bucket -}}
{{- range .backup.closed }}{{- if eq .directory $.backup.restoreFrom }}{{- $found = .bucket | default $.bucket }}{{- end }}{{- end -}}
{{- $found -}}
{{- end }}
{{- define "datalake.backup.restoreStore" -}}
{{- if eq (include "datalake.backup.sourceBucket" .) (include "datalake.backup.bucket" .) -}}
{{- include "datalake.backup.store" . -}}
{{- else -}}
restore-{{ .backup.restoreFrom }}
{{- end -}}
{{- end }}

{{- /*
What a Cluster gets for its backups (values.yaml `backups`). Argument: a dict with
`name` (the Cluster), `backup` (its block in values) and `enabled`.
*/}}
{{- define "datalake.backup.plugins" -}}
{{- if .enabled }}
  # templates/db-backups.yaml. `enabled` and `isWALArchiver` are written out also
  # where they equal the CRD's default: the live object has them, and would show
  # OutOfSync. `isWALArchiver: false` is NOT a way to stop the archiving.
  plugins:
    - name: barman-cloud.cloudnative-pg.io
      enabled: true
      isWALArchiver: true
      parameters:
        barmanObjectName: {{ include "datalake.backup.store" . }}
        serverName: {{ .backup.directory | default "none" | quote }}
{{- with .backup.restoreFrom }}
  externalClusters:
    - name: backup
      plugin:
        name: barman-cloud.cloudnative-pg.io
        enabled: true
        isWALArchiver: false
        parameters:
          barmanObjectName: {{ include "datalake.backup.restoreStore" $ }}
          serverName: {{ . | quote }}
{{- end }}
{{- end }}
{{- end }}
