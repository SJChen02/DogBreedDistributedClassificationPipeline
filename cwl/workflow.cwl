#!/usr/bin/env cwl-runner
# Main workflow for one full pipeline run.
# It creates a job, builds the manifest, loads it, runs inference, and exports the result file.
# The heavy parallel work happens inside the Spark inference step.
cwlVersion: v1.2
class: Workflow

inputs:
  dataset_name:
    type: string
    doc: "Name recorded for this run."
  model_name:
    type: string
    doc: "Model name to use for inference."
  dataset_url:
    type: string?
    doc: "Optional source URL saved with the run."
  notes:
    type: string?
    doc: "Optional note about this run."
  dataset_root:
    type: string
    doc: "Dataset folder path on the workers."
  worker_ip:
    type: string?
    doc: "Optional worker IP override for the manifest step."
  limit:
    type: int?
    doc: |
      Optional limit on how many images to process.
      Mainly used for smoke testing.
  spark_master:
    type: string?
    doc: "Optional Spark master URL override."
  export_format:
    type:
      type: enum
      symbols: [csv, jsonl]
    default: csv
    doc: "Output format for the final results file."

outputs:
  job_id_file:
    type: File
    outputSource: create_job/job_id_file
    doc: "File containing the job_id for this run."
  results:
    type: File
    outputSource: export_results/results
    doc: "Final per-image results file."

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
