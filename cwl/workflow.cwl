#!/usr/bin/env cwl-runner
# End-to-end dog-breed classification pipeline.
#
# Steps chain on File dependencies. The job_id flows through as a File
# produced by create_job and re-emitted by import_manifest and inference.
#
# Parallelism inside inference is Spark's responsibility, not CWL's.
cwlVersion: v1.2
class: Workflow

inputs:
  dataset_name:
    type: string
    doc: "Recorded in workflow_runs.dataset_name."
  model_name:
    type: string
    doc: "Actual inference model key and recorded workflow_runs.model_name value."
  dataset_url:
    type: string?
    doc: "Optional source URL, recorded for provenance."
  notes:
    type: string?
    doc: "Optional free-form operator note."
  dataset_root:
    type: string
    doc: "Dataset root path on workers (e.g. /opt/datasets/lextoumbourou_dogs-world)."
  worker_ip:
    type: string?
    doc: "Optional override for the prepare_manifest hop (defaults to worker-01)."
  limit:
    type: int?
    doc: |
      Optional cap on the number of images processed. Threaded to
      prepare_manifest.py --limit N. Intended for smoke testing.
  spark_master:
    type: string?
    doc: "Optional override for the Spark master URL."
  export_format:
    type:
      type: enum
      symbols: [csv, jsonl]
    default: csv
    doc: "Output format for the final export."

outputs:
  job_id_file:
    type: File
    outputSource: create_job/job_id_file
    doc: "The job_id file minted by create_job."
  results:
    type: File
    outputSource: export_results/results
    doc: "The final per-image export (results-<job_id>.{csv,jsonl})."

steps:

  create_job:
    run: tools/create_job.cwl
    in:
      dataset_name: dataset_name
      model_name: model_name
      dataset_url: dataset_url
      notes: notes
    out: [job_id_file]

  prepare_manifest:
    run: tools/prepare_manifest.cwl
    in:
      job_id_file: create_job/job_id_file
      dataset_root: dataset_root
      worker_ip: worker_ip
      limit: limit
    out: [manifest]

  import_manifest:
    run: tools/import_manifest.cwl
    in:
      job_id_file: create_job/job_id_file
      manifest: prepare_manifest/manifest
    out: [job_id_file_out]

  inference:
    run: tools/inference.cwl
    in:
      job_id_file: import_manifest/job_id_file_out
      dataset_root: dataset_root
      model_name: model_name
      spark_master: spark_master
    out: [job_id_file_out]

  export_results:
    run: tools/export_results.cwl
    in:
      job_id_file: inference/job_id_file_out
      format: export_format
    out: [results]
