import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
import os

# 1. Define the conversion function
def convert_kpa_to_psi(element):
    try:
        # Assume input is a string like "100" (kPa)
        kpa = float(element.decode('utf-8'))
        psi = kpa / 6.895
        return f"{psi:.2f}".encode('utf-8')
    except:
        return b"0.0"

# 2. Setup the Pipeline
project_id = os.environ.get('PROJECT')
options = PipelineOptions()
options.view_as(StandardOptions).streaming = True

p = beam.Pipeline(options=options)

# 3. The Logic Flow
(p
 | 'ReadFromPubSub' >> beam.io.ReadFromPubSub(topic=f"projects/{project_id}/topics/smart_input")
 | 'ConvertToPsi' >> beam.Map(convert_kpa_to_psi)
 | 'WriteToPubSub' >> beam.io.WriteToPubSub(topic=f"projects/{project_id}/topics/smart_output")
)

p.run().wait_until_finish()