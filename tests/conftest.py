from pathlib import Path
import sys


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPOSITORY_ROOT))
sys.path.insert(0, str(REPOSITORY_ROOT / "stream-producer"))
sys.path.insert(0, str(REPOSITORY_ROOT / "kinesis_firehose"))
