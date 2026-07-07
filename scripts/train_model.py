from stream_inference.config import get_settings
from stream_inference.modeling import train_and_save

settings = get_settings()
_, baseline = train_and_save(settings.model_path, settings.baseline_path)
print(baseline)
