import subprocess
import sys

print("Python executable:", sys.executable)

p = subprocess.run(
    [
        sys.executable,
        "-c",
        "import pyspark.worker; print(123)"
    ],
    capture_output=True,
    text=True
)

print("Return code:", p.returncode)
print("Output:", p.stdout)
print("Error:", p.stderr)