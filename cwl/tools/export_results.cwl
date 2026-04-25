#!/usr/bin/env cwl-runner
# Export the final results file for one job.
# The step can write either CSV or JSONL and returns whichever file was created.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/export_results.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id file from the previous step."
    inputBinding:
      position: 1
  format:
    type:
      type: enum
      symbols: [csv, jsonl]
    default: csv
    doc: "Output file format."
    inputBinding:
      position: 2

outputs:
  results:
    type: File
    doc: "Final exported results file."
    outputBinding:
      glob: ["results-*.csv", "results-*.jsonl"]
