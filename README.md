# QueuePress

Aynı SQLite dosyası üzerinden birden fazla worker çalıştırabilen kalıcı bir iş kuyruğu. Bir worker durursa geçici sahiplik süresi dolan iş, deneme hakkı kaldığı sürece başka bir worker tarafından alınabilir.

*English summary: A durable SQLite job queue with expiring leases, token-checked completion, and idempotent submission.*

## Kurulum ve örnek akış

Python 3.11+ ve Python’un kullandığı SQLite 3.35+ gerekir. Kuyruğun örnek işi, girilen metnin SHA-256 özetini hesaplar.

```sh
git clone https://github.com/goksuduzgun-stack/queuepress.git
cd queuepress
python3 queuepress.py submit welcome "hello world"
python3 queuepress.py work --once
python3 queuepress.py list
```

Son komutta `welcome` işi `done` durumunda ve özet değeri `result` alanında görünür. Sürekli çalışan bir worker için `python3 queuepress.py work` kullan. `--database dosya.sqlite3` seçeneğini alt komuttan önce ekleyerek ayrı bir kuyruk açabilirsin.

## İş yaşam döngüsü

| Durum | Anlamı |
| --- | --- |
| `queued` | İş, çalışmaya hazır olacağı zamanı bekliyor. |
| `running` | İş bir worker tarafından süreli olarak alındı. |
| `done` | Geçerli sahiplik süresi içinde sonuç kaydedildi. |
| `failed` | İş izin verilen deneme sayısını tüketti. |

- Aynı gönderim anahtarı, metin ve deneme sayısıyla ikinci kez çağrılırsa mevcut iş kimliği döner. Aynı anahtarla farklı bir istek hata verir.
- Worker bir iş aldığında kuyruk benzersiz bir sahiplik belirteci ve son geçerlilik zamanı üretir. Süresi dolan worker, işi daha sonra tamamlasa bile sonuca yazamaz.
- Bildirilen hatalar, 300 saniyeye kadar artan bekleme süreleriyle yeniden denenir. Deneme sınırı `submit --attempts` ile ayarlanabilir.

İşler en az bir kez yürütülebilir. Harici bir sisteme yazan yeni bir iş eklendiğinde o işlemin de yinelenen çalıştırmaları tolere etmesi gerekir.

## Testler

```sh
python3 -m unittest -v
```

Beş test, paralel worker’ların aynı işi bir kez almasını, süresi dolmuş çalışanın sonucu değiştirememesini, yeniden deneme gecikmesini, son denemenin zaman aşımını ve yinelenen gönderimleri doğrular.
