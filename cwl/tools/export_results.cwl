#!/usr/bin/env cwl-runner
# Export the final per-image results (manifest LEFT JOIN inference_results)
# to a CSV or JSONL file. The file is picked up from the step's working
# directory by a dual glob covering both formats.
cwlVersion: v1.2
class: CommandLineTool

baseCommand: [/opt/eda2cw/scripts/cwl_wrappers/export_results.sh]

inputs:
  job_id_file:
    type: File
    doc: "job_id passed through from inference."
    inputBinding:
      position: 1
  format:
    type:
      type: enum
      symbols: [csv, jsonl]
    default: csv
    doc: "Output format. csv is spreadsheet-friendly; jsonl streams better for 313k rows."
    inputBinding:
      position: 2

outputs:
  results:
    type: File
    doc: "Exported results file (results-<job_id>.csv or results-<job_id>.jsonl)."
    outputBinding:
      glob: ["results-*.csv", "results-*.jsonl"]
