#!/usr/bin/env cwl-runner
# Run the main inference step through Spark.
# The wrapper starts spark-submit with the job_id, dataset path, and chosen model.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/inference.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id file from import_manifest."
    inputBinding:
      position: 1
  dataset_root:
    type: string
    doc: "Dataset folder path on every worker."
    inputBinding:
      position: 2
  model_name:
    type: string
    doc: "Model name to use."
    inputBinding:
      position: 3
  spark_master:
    type: string?
    doc: "Optional Spark master URL override."
    inputBinding:
      position: 4

stdout: job_id_infer.txt

outputs:
  job_id_file_out:
    type: File
    doc: "The same job_id file, passed on to export_results."
    outputBinding:
      glob: job_id_infer.txt
