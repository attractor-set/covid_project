import json
import time
from urllib.request import urlopen, urlretrieve
from pathlib import Path

bronze = Path('/workspace/bronze')
bronze.mkdir(parents=True, exist_ok=True)
source = bronze / 'metadata.csv'
url = 'https://raw.githubusercontent.com/ieee8023/covid-chestxray-dataset/master/metadata.csv'
if not source.exists():
    temporary = source.with_suffix('.tmp')
    urlretrieve(url, temporary)
    temporary.replace(source)
print(source)

# Проверка регистрации двух рабочих узлов.
for _ in range(60):
    try:
        with urlopen('http://spark-master:8080/json/', timeout=3) as response:
            workers = json.load(response)['workers']
        if sum(w['state'] == 'ALIVE' for w in workers) >= 2:
            print('Spark: 2 workers ready')
            break
    except (OSError, ValueError, KeyError):
        pass
    time.sleep(2)
else:
    raise RuntimeError('Spark workers are not ready')
