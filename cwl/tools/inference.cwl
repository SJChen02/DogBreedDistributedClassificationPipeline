#!/usr/bin/env cwl-runner
# Run distributed torchvision inference via spark-submit.
#
# The shell wrapper sets PYSPARK_DRIVER_PYTHON and PYSPARK_PYTHON to the
# two disjoint venvs and builds the spark-submit command line. The selected
# model key is threaded straight through to inference.py, which resolves it
# via its internal torchvision registry.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/inference.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id passed through from import_manifest."
    inputBinding:
      position: 1
  dataset_root:
    type: string
    doc: "Absolute path on every worker; threaded to inference.py --dataset-root."
    inputBinding:
      position: 2
  model_name:
    type: string
    doc: "Supported torchvision model registry key (e.g. vit_h_14_imagenet1k_swag_e2e_v1)."
    inputBinding:
      position: 3
  spark_master:
    type: string?
    doc: "Optional override for the Spark master URL. Defaults to spark://10.134.12.33:7077."
    inputBinding:
      position: 4

stdout: job_id_infer.txt

outputs:
  job_id_file_out:
    type: File
    doc: "Pass-through job_id File; gates export_results on inference completing."
    outputBinding:
      glob: job_id_infer.txt
