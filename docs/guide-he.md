# מדריך מקיף לספריית krossdb

> גרסת הספריה במדריך: **0.3.0** (ענף `main`, דצמבר 2026, כולל השינויים שמוזגו ב-PR 61–65 ו-67).
> כל דוגמאות הקוד בפרקים 4–13 הורצו בפועל מול SQLite לפני כתיבת המדריך.

---

## תוכן העניינים

1. [מה זו הספריה ולמה היא טובה](#1-מה-זו-הספריה-ולמה-היא-טובה)
2. [התקנה](#2-התקנה)
3. [מושגי יסוד: חמשת אבני הבניין](#3-מושגי-יסוד-חמשת-אבני-הבניין)
4. [הגדרת חיבורים למסדי נתונים](#4-הגדרת-חיבורים-למסדי-נתונים)
5. [מודל (Entity) וטבלה](#5-מודל-entity-וטבלה)
6. [Repository: יצירה, קריאה, עדכון, מחיקה](#6-repository-יצירה-קריאה-עדכון-מחיקה)
7. [חיפוש, סינון, מיון ודפדוף](#7-חיפוש-סינון-מיון-ודפדוף)
8. [פעולות מרובות (Bulk)](#8-פעולות-מרובות-bulk)
9. [טרנזקציות עם Unit of Work](#9-טרנזקציות-עם-unit-of-work)
10. [טיפול בשגיאות](#10-טיפול-בשגיאות)
11. [בקשות "בדיוק פעם אחת" (Idempotency)](#11-בקשות-בדיוק-פעם-אחת-idempotency)
12. [מספור רץ לפי הורה](#12-מספור-רץ-לפי-הורה)
13. [אירועים ו-Outbox](#13-אירועים-ו-outbox)
14. [ריבוי לקוחות (Multi-tenancy)](#14-ריבוי-לקוחות-multi-tenancy)
15. [סכימה הצהרתית ב-YAML/JSON](#15-סכימה-הצהרתית-ב-yamljson)
16. [מיגרציות (שינויי מבנה לאורך זמן)](#16-מיגרציות-שינויי-מבנה-לאורך-זמן)
17. [שורת הפקודה (CLI)](#17-שורת-הפקודה-cli)
18. [מטמון (Redis)](#18-מטמון-redis)
19. [MongoDB](#19-mongodb)
20. [Qdrant (מסד וקטורי)](#20-qdrant-מסד-וקטורי)
21. [עמידות: ניסיונות חוזרים ו-Circuit Breaker](#21-עמידות-ניסיונות-חוזרים-ו-circuit-breaker)
22. [לוגים, מזהה בקשה, מדדים ומעקב](#22-לוגים-מזהה-בקשה-מדדים-ומעקב)
23. [דוגמה מלאה: שירות הזמנות](#23-דוגמה-מלאה-שירות-הזמנות)
24. [בדיקות (Tests)](#24-בדיקות-tests)
25. [תקלות נפוצות ופתרונן](#25-תקלות-נפוצות-ופתרונן)
26. [כרטיס עזר מהיר](#26-כרטיס-עזר-מהיר)
27. [שימוש מינימלי: מ-Amandex ל-krossdb](#27-שימוש-מינימלי-מ-amandex-ל-krossdb)

---

## 1. מה זו הספריה ולמה היא טובה

**krossdb** היא ספריית Python אסינכרונית (async) שנותנת **ממשק אחיד** לעבודה מול כמה סוגי מסדי נתונים:

| משפחה | מסדים נתמכים | דרייבר |
|---|---|---|
| טבלאי (רלציוני) | PostgreSQL, MySQL, SQLite | SQLAlchemy async (asyncpg / asyncmy / aiosqlite) |
| מסמכים | MongoDB | Motor |
| וקטורי | Qdrant | qdrant-client |

הרעיון המרכזי: הקוד העסקי שלך מדבר עם `Repository` ו-`UnitOfWork` של krossdb, ולא עם דרייבר מסוים. לכן:

- **אותן פעולות** (`create`, `get_by_id`, `find`, `update`, `delete`, `bulk_*`) בכל מסד.
- **אותן שגיאות**: כל שגיאה היא תת-מחלקה של `KrossDBError`. שגיאות של הדרייבר (asyncpg, pymongo וכו') מתורגמות במקום אחד ולא "דולפות" לקוד שלך.
- **אותה התנהגות עמידות**: ניסיונות חוזרים, Circuit Breaker, ניתוב קריאות לשרתי Replica.
- **יכולות מוכנות**: טרנזקציות, Outbox לאירועים, מניעת כפילות בקשות, מספור רץ, הפרדת לקוחות (tenants), מיגרציות, לוגים מובנים, מדדים ו-tracing.

### מבנה התיקיות בקוד

```
src/krossdb/
├── core/            הגדרות, enums, היררכיית שגיאות, תרגום שגיאות דרייבר, לוגים, context
├── interfaces/      מחלקות בסיס מופשטות: Adapter, Repository, UnitOfWork, Cache, Events
├── adapters/        מימושים לכל מסד: relational/ document/ vector/
├── repositories/    SQLAlchemyRepository, MongoDBRepository, QdrantRepository
├── uow/             SQLAlchemyUnitOfWork, SQLAlchemyIdempotencyStore, allocate_next_number
├── cache/           RedisCache
├── resilience/      CircuitBreaker, with_retry
├── events/          InMemoryEventDispatcher, Outbox stores, OutboxRelay
├── observability/   מדדים, tracing, audit
├── multitenancy/    TenantScopedRepository
├── factory/         DatabaseFactory
├── models/          Entity, AuditRecord
├── schema/          סכימה הצהרתית (YAML/JSON) → SQLAlchemy MetaData
├── migrations/      planner + runner למיגרציות, חיבור ל-Alembic
└── cli/             הפקודה krossdb
```

---

## 2. התקנה

דרישה: **Python 3.11 ומעלה**.

```bash
pip install krossdb                 # ליבה בלבד (בלי דרייברים)
pip install "krossdb[postgres]"     # + asyncpg
pip install "krossdb[mysql]"        # + asyncmy
pip install "krossdb[sqlite]"       # + aiosqlite
pip install "krossdb[mongodb]"      # + motor, pymongo
pip install "krossdb[vector]"       # + qdrant-client
pip install "krossdb[cache]"        # + redis
pip install "krossdb[migrations]"   # + alembic, sqlparse
pip install "krossdb[otel-exporters]"  # יצוא OpenTelemetry
pip install "krossdb[all]"          # הכל
```

אפשר לשלב: `pip install "krossdb[postgres,migrations,cache]"`.

**למה זה מחולק?** הספריה טוענת את הדרייבר רק כשמגדירים חיבור מאותו סוג. אם התקנת רק `postgres`, לא צריך את Motor או Qdrant. אם תגדיר חיבור MongoDB בלי להתקין `mongodb`, תקבל `ConfigurationError` עם ההוראה המדויקת מה להתקין.

### התקנה לפיתוח מתוך עותק של הקוד

```bash
git clone https://github.com/ayal408/krossdb
cd krossdb
pip install -e ".[dev]"
```

בדיקה שהכל עובד:

```bash
krossdb version          # מדפיס 0.3.0
python examples/quickstart.py
```

---

## 3. מושגי יסוד: חמשת אבני הבניין

```
 ConnectionConfig ──► DatabaseFactory ──► Adapter ──► Repository ──► הקוד שלך
   (איך מתחברים)      (מנהל חיבורים)     (חיבור חי)    (פעולות על טבלה)
                                              ▲
                                       UnitOfWork (טרנזקציה)
```

| רכיב | מה הוא עושה | איפה |
|---|---|---|
| `ConnectionConfig` | מתאר מסד אחד: שם, סוג, כתובות (DSN), Pool, Retry, Circuit Breaker | `krossdb` |
| `DatabaseFactory` | מקבל רשימת הגדרות, פותח את כל החיבורים וסוגר אותם בסוף | `krossdb` |
| Adapter | החיבור החי למסד (למשל `PostgresAdapter`). מקבלים אותו מ-`factory.get("name")` | `krossdb.adapters.*` |
| Repository | פעולות CRUD על טבלה/אוסף אחד, עם מודל Pydantic | `krossdb.repositories.*` |
| Unit of Work | עוטף כמה פעולות בטרנזקציה אחת | `krossdb.uow.sqlalchemy_uow` |

ובנוסף:

| רכיב | מה הוא עושה |
|---|---|
| `Entity` | מחלקת בסיס למודלים, עם `id`, `tenant_id`, `created_at`, `updated_at`, `version` |
| `KrossDBError` | אב כל השגיאות |

---

## 4. הגדרת חיבורים למסדי נתונים

### 4.1 הגדרה בקוד

```python
from krossdb import ConnectionConfig, DatabaseKind, NodeConfig, RoutingRole

config = ConnectionConfig(
    name="primary",                       # שם לוגי, דרכו שולפים את ה-Adapter
    kind=DatabaseKind.POSTGRESQL,         # POSTGRESQL / MYSQL / SQLITE / MONGODB / QDRANT
    nodes=[
        NodeConfig(dsn="postgresql+asyncpg://user:pass@db-master:5432/app",
                   role=RoutingRole.MASTER),
    ],
)
```

### 4.2 כתובות (DSN) לפי סוג מסד

| מסד | דוגמת DSN |
|---|---|
| PostgreSQL | `postgresql+asyncpg://user:pass@host:5432/dbname` |
| MySQL | `mysql+asyncmy://user:pass@host:3306/dbname` |
| SQLite (קובץ) | `sqlite+aiosqlite:////absolute/path/app.db` (ארבעה לוכסנים לנתיב מלא) |
| SQLite (זיכרון) | `sqlite+aiosqlite:///:memory:` |
| MongoDB | `mongodb://user:pass@host:27017/dbname` (**חובה** לציין שם מסד בכתובת) |
| Qdrant | `http://host:6333` |

ה-DSN נשמר כ-`SecretStr`, כך שהסיסמה לא מודפסת בלוגים או ב-`repr`.

### 4.3 שרת ראשי + שרתי קריאה (Replicas)

```python
config = ConnectionConfig(
    name="primary",
    kind=DatabaseKind.POSTGRESQL,
    nodes=[
        NodeConfig(dsn="postgresql+asyncpg://u:p@master:5432/app",   role=RoutingRole.MASTER),
        NodeConfig(dsn="postgresql+asyncpg://u:p@replica1:5432/app", role=RoutingRole.REPLICA, weight=2),
        NodeConfig(dsn="postgresql+asyncpg://u:p@replica2:5432/app", role=RoutingRole.REPLICA, weight=1),
    ],
)
```

איך זה עובד:

- **כתיבות** (`create`, `update`, `delete`, `bulk_*`) הולכות תמיד ל-Master.
- **קריאות** (`get_by_id`, `find`, `count`) מתחלקות בין ה-Replicas לפי `weight` (round-robin משוקלל). בדוגמה, replica1 מקבל פי 2 קריאות.
- אם ה-Circuit Breaker של Replica פתוח, הקריאה עוברת ל-Master.
- `update` קורא את השורה המעודכנת **מה-Master** (Replica עלול לפגר).
- בתוך Unit of Work **הכל** הולך ל-Master.
- חובה לפחות Master אחד, אחרת `ValueError` כבר ביצירת ההגדרה.
- בהתחברות נבדק רק ה-Master. Replica שלא זמין לא מונע עלייה של האפליקציה.

### 4.4 כל אפשרויות ההגדרה

```python
from krossdb import ConnectionConfig, PoolConfig, RetryConfig, CircuitBreakerConfig

config = ConnectionConfig(
    name="primary",
    kind=DatabaseKind.POSTGRESQL,
    nodes=[...],
    pool=PoolConfig(
        min_size=1,                    # ברירת מחדל 1
        max_size=10,                   # גודל Pool (pool_size), ברירת מחדל 10
        max_overflow=5,                # חיבורים נוספים מעבר ל-max_size
        connect_timeout_seconds=5.0,
        pool_recycle_seconds=1800.0,   # מחזור חיבורים כל חצי שעה
    ),
    retry=RetryConfig(
        max_attempts=5,                # 1–20
        initial_backoff_seconds=0.2,
        max_backoff_seconds=10.0,
        multiplier=2.0,                # השהייה מוכפלת בכל ניסיון
        jitter=True,                   # רעש אקראי למניעת "עדר"
    ),
    circuit_breaker=CircuitBreakerConfig(
        failure_threshold=5,           # כמה כשלים רצופים פותחים את המפסק
        recovery_timeout_seconds=30.0, # כמה זמן הוא נשאר פתוח
        half_open_max_calls=1,         # כמה קריאות ניסיון במצב "חצי פתוח"
    ),
    echo=False,                        # True מדפיס כל SQL (לפיתוח)
    isolation_level=None,
)
```

כל אובייקטי ההגדרה הם **frozen** (לא ניתנים לשינוי אחרי יצירה).

### 4.5 קובץ `krossdb.yaml`

הפקודה `krossdb init` יוצרת קובץ התחלתי:

```yaml
connections:
  - name: primary
    kind: postgresql
    nodes:
      - dsn: "postgresql+asyncpg://user:password@localhost:5432/app"
        role: master
      # - dsn: "postgresql+asyncpg://user:password@replica-host:5432/app"
      #   role: replica
    pool:
      min_size: 1
      max_size: 10
    retry:
      max_attempts: 5
    circuit_breaker:
      failure_threshold: 5
```

טעינה שלו מהקוד (כך בדיוק עושה גם ה-CLI):

```python
import yaml
from krossdb import ConnectionConfig

raw = yaml.safe_load(open("krossdb.yaml", encoding="utf-8"))
configs = [ConnectionConfig.model_validate(c) for c in raw["connections"]]
```

> **טיפ:** אל תשמור סיסמאות בקובץ שנכנס ל-git. אפשר לבנות את ה-DSN ממשתני סביבה בקוד, או להחזיק קובץ yaml נפרד לכל סביבה שלא נכנס למאגר.

### 4.6 DatabaseFactory

```python
from krossdb import DatabaseFactory

async with DatabaseFactory([pg_config, mongo_config]) as factory:
    pg = factory.get("primary")         # PostgresAdapter
    mongo = factory.get("events")       # MongoDBAdapter
    ...
# ביציאה מהבלוק כל החיבורים נסגרים
```

התנהגות חשובה:

- **הכל או כלום:** אם חיבור אחד נכשל ב-`connect_all()`, כל מה שכבר נפתח נסגר והשגיאה עולה.
- שמות כפולים → `ConfigurationError` מיד.
- `factory.get("x")` כשהחיבור לא קיים → `ConfigurationError` עם הסבר.
- `"primary" in factory` בודק אם חיבור פתוח.
- `await factory.health_check_all()` מחזיר `{name: HealthCheckResult}`.

אם לא רוצים `async with` (למשל באפליקציית FastAPI עם lifespan):

```python
factory = DatabaseFactory(configs)
await factory.connect_all()     # בעליית האפליקציה
...
await factory.disconnect_all()  # בכיבוי
```

### 4.7 בדיקת תקינות

```python
result = await adapter.health_check()
print(result.status)       # HealthStatus.HEALTHY / DEGRADED / UNHEALTHY
print(result.latency_ms)
print(result.detail)       # למשל "1 replica(s) unreachable"
```

`DEGRADED` = ה-Master תקין אבל חלק מה-Replicas לא.

---

## 5. מודל (Entity) וטבלה

### 5.1 המודל

כל מודל הוא מחלקת Pydantic v2. מומלץ לרשת מ-`Entity`:

```python
from krossdb import Entity

class Widget(Entity):
    name: str
    quantity: int = 0
    note: str | None = None
```

`Entity` מוסיף אוטומטית:

| שדה | סוג | ברירת מחדל | למה |
|---|---|---|---|
| `id` | `uuid.UUID` | `uuid4()` חדש | מזהה יציב, נוצר בצד הקוד |
| `tenant_id` | `str \| None` | `None` | הפרדת לקוחות (פרק 14) |
| `created_at` | `datetime` (עם אזור זמן UTC) | עכשיו | |
| `updated_at` | `datetime` (UTC) | עכשיו | |
| `version` | `int ≥ 1` | `1` | לשימוש בנעילה אופטימית |

הגדרות המודל: `extra="forbid"` (שדה לא מוכר → שגיאה), `validate_assignment=True`, `from_attributes=True`.

> **שים לב:** `updated_at` ו-`version` **לא** מתעדכנים אוטומטית ב-`update()`. אם אתה צריך אותם, העבר אותם בעצמך ב-`changes`.

### 5.2 הטבלה (SQL)

krossdb לא משתמשת ב-ORM. מגדירים `Table` של SQLAlchemy Core (או טוענים מ-YAML, פרק 15). **כל שדה במודל חייב עמודה בטבלה באותו שם**, כי `create` מכניס את `model_dump()` כמו שהוא.

```python
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid

metadata = MetaData()

widgets_table = Table(
    "widgets", metadata,
    # השדות של Entity
    Column("id", Uuid, primary_key=True),
    Column("tenant_id", String(64), nullable=True),
    Column("created_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True)),
    Column("version", Integer),
    # השדות שלך
    Column("name", String(100), unique=True),
    Column("quantity", Integer),
    Column("note", String(100), nullable=True),
)
```

> **מלכודת נפוצה:** עמודות תאריך חייבות להיות `DateTime(timezone=True)`. ב-PostgreSQL, `DateTime` רגיל הוא `TIMESTAMP WITHOUT TIME ZONE`, ו-asyncpg יסרב לשמור בו תאריך עם אזור זמן.

### 5.3 יצירת הטבלאות

לפיתוח ובדיקות:

```python
async with adapter.acquire() as session:
    await session.run_sync(lambda s: metadata.create_all(s.connection()))
```

לסביבת אמת: השתמש ב-`krossdb schema create` או במיגרציות (פרקים 15–17).

### 5.4 מפתח ראשי בשם אחר

```python
repo = SQLAlchemyRepository(adapter, table, Model, id_column="order_number")
```

---

## 6. Repository: יצירה, קריאה, עדכון, מחיקה

```python
from krossdb.repositories.relational_repository import SQLAlchemyRepository

repo = SQLAlchemyRepository(adapter, widgets_table, Widget)
```

אותו `SQLAlchemyRepository` עובד מול PostgreSQL, MySQL ו-SQLite.

### 6.1 יצירה

```python
widget = await repo.create(Widget(name="gizmo", quantity=10))
print(widget.id)    # ה-UUID שנוצר בקוד
```

כפילות במפתח ייחודי → `DuplicateRecordError`.

### 6.2 קריאה לפי מזהה

```python
w = await repo.get_by_id(widget_id)            # מחזיר None אם לא קיים
w = await repo.get_by_id_or_raise(widget_id)   # זורק RecordNotFoundError אם לא קיים
```

### 6.3 עדכון חלקי

```python
updated = await repo.update(widget.id, {"quantity": 25})
print(updated.quantity)   # 25, נקרא מחדש מה-Master
```

- רק השדות שב-`changes` משתנים.
- `changes` ריק → `ValidationError_`.
- שם עמודה שלא קיים → `ValidationError_` ("Unknown column ...").
- מזהה שלא קיים → `RecordNotFoundError`.

**עדכון מותנה** (`extra_criteria`): התנאי נוסף לאותה שאילתת UPDATE, כך שאין מרוץ בין בדיקה לפעולה:

```python
from krossdb.interfaces.repository import FieldFilter, Operator

# עדכן רק אם הגרסה עדיין 3 (נעילה אופטימית)
await repo.update(
    widget.id,
    {"quantity": 30, "version": 4},
    extra_criteria=[FieldFilter(field="version", value=3)],
)
# אם מישהו אחר כבר עדכן, יעלה RecordNotFoundError
```

### 6.4 מחיקה

```python
deleted: bool = await repo.delete(widget.id)   # True אם נמחקה שורה
await repo.delete(widget.id, extra_criteria=[FieldFilter(field="quantity", value=0)])
```

### 6.5 בדיקת קיום וספירה

```python
await repo.exists({"name": "gizmo"})   # True / False
await repo.count({"quantity": 0})      # מספר
await repo.count()                     # כל השורות
```

---

## 7. חיפוש, סינון, מיון ודפדוף

### 7.1 סינון פשוט (שוויון)

מילון = "וגם" בין כל השדות, כולם בשוויון:

```python
page = await repo.find({"quantity": 0, "note": None})
```

### 7.2 סינון עשיר עם `FieldFilter`

```python
from krossdb.interfaces.repository import FieldFilter, Operator

page = await repo.find([
    FieldFilter(field="quantity", operator=Operator.GTE, value=5),
    FieldFilter(field="name", operator=Operator.CONTAINS, value="gi"),
])
```

כל רשימת מסננים = "וגם" (AND).

| אופרטור | משמעות | דוגמה ל-`value` |
|---|---|---|
| `EQ` (ברירת מחדל) | שווה | `5` |
| `NE` | שונה | `5` |
| `GT` / `GTE` | גדול / גדול-שווה | `10` |
| `LT` / `LTE` | קטן / קטן-שווה | `10` |
| `IN` | אחד מתוך רשימה | `["a", "b"]` |
| `NOT_IN` | לא אחד מתוך רשימה | `["a", "b"]` |
| `CONTAINS` | מכיל טקסט (תווים מיוחדים כמו `%` מטופלים) | `"gi"` |
| `IS_NULL` | ריק | בלי `value` (או `True`) = **ריק**; `value=False` = **לא ריק** |

```python
# כל השורות שאין להן הערה
await repo.count([FieldFilter(field="note", operator=Operator.IS_NULL)])
# כל השורות שיש להן הערה
await repo.count([FieldFilter(field="note", operator=Operator.IS_NULL, value=False)])
```

שם שדה שלא קיים → `ValidationError_`. אופרטור שהמסד לא יודע לבטא → `UnsupportedOperationError` (לעולם לא "בערך").

> אין כרגע "או" (OR). לשאילתות מורכבות עבור ישירות ל-SQLAlchemy דרך `adapter.acquire()` (ראה 9.7).

### 7.3 מיון

```python
from krossdb import SortSpec

page = await repo.find(
    sort=[SortSpec(field="quantity", descending=True), SortSpec(field="name")],
)
```

תמיד נוסף מיון לפי המפתח הראשי בסוף (אם לא ביקשת אותו), כדי שהדפדוף יהיה יציב ולא יחזיר שורות כפולות או ידלג.

### 7.4 דפדוף

```python
page = await repo.find(criteria, limit=20, offset=40)

page.items      # list[Widget]
page.total      # כמה תוצאות בסך הכל
page.limit      # 20
page.offset     # 40
page.has_more   # האם יש עוד עמוד
```

- `limit` ברירת מחדל 50, חייב להיות חיובי.
- `offset` לא שלילי.

לולאה על כל התוצאות:

```python
offset = 0
while True:
    page = await repo.find({"tenant_id": "t1"}, limit=100, offset=offset)
    for item in page.items:
        handle(item)
    if not page.has_more:
        break
    offset += page.limit
```

---

## 8. פעולות מרובות (Bulk)

### 8.1 יצירה מרובה, עם הצלחה חלקית

```python
result = await repo.bulk_create([Widget(name="d"), Widget(name="a"), Widget(name="e")])

result.success_count   # 2
result.failure_count   # 1
result.failed          # {1: "UNIQUE constraint failed: widgets.name"}  (אינדקס → הודעה)
result.succeeded       # רשימת המודלים שנוצרו
result.all_succeeded   # False
```

כל פריט רץ ב-SAVEPOINT משלו, כך שכישלון של פריט אחד לא מפיל את האחרים, וגם לא את הטרנזקציה החיצונית אם אתה בתוך Unit of Work.

### 8.2 עדכון מרובה

```python
result = await repo.bulk_update({
    id1: {"quantity": 1},
    id2: {"quantity": 2, "note": "x"},
})
# מזהה שלא קיים מופיע ב-result.failed
```

### 8.3 מחיקה מרובה

```python
n: int = await repo.bulk_delete([id1, id2, id3])   # כמה נמחקו בפועל
```

---

## 9. טרנזקציות עם Unit of Work

### 9.1 שימוש בסיסי

```python
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

async with SQLAlchemyUnitOfWork(adapter) as uow:
    await orders.create(order)
    await stock.update(item_id, {"quantity": new_qty})
    await uow.commit()
```

כל קריאה ל-repository **שמשתמש באותו adapter** בתוך הבלוק נכנסת אוטומטית לטרנזקציה. אין צורך להעביר session.

### 9.2 הכללים

| מצב | מה קורה |
|---|---|
| קראת `await uow.commit()` | הכל נשמר |
| נזרקה שגיאה בתוך הבלוק | **rollback** אוטומטי, השגיאה ממשיכה לעלות |
| יצאת מהבלוק **בלי** `commit()` | **rollback**! (הספריה לא מנחשת. שכחת commit = לא נשמר) |
| `await uow.rollback()` מפורש | ביטול |
| פתיחת אותו uow פעמיים במקביל | `TransactionAlreadyActiveError` |
| `commit()` מחוץ לבלוק | `NoActiveTransactionError` |

### 9.3 מחוץ ל-Unit of Work

כל קריאה בודדת ל-repository היא טרנזקציה קצרה משלה ונשמרת מיד (כמו autocommit).

### 9.4 טרנזקציה נפרדת בתוך Unit of Work: `separate()`

לפעמים צריך לשמור משהו **גם אם הטרנזקציה הגדולה תתבטל**: שורת יומן, סימון "ניסיון חיוב", רישום שגיאה. `adapter.separate()` פותח חיבור נפרד עם טרנזקציה משלו:

```python
async with SQLAlchemyUnitOfWork(adapter) as uow:
    await payments.create(payment)

    async with adapter.separate():           # חיבור וטרנזקציה נפרדים
        await audit.create(AuditRow(action="charge-attempt"))

    raise PaymentFailed()   # התשלום מתבטל, שורת היומן נשארת
```

- בתוך הבלוק כל ה-repositories וה-`acquire()` עובדים על החיבור הנפרד.
- ביציאה תקינה מהבלוק: commit. שגיאה בתוך הבלוק: rollback של הבלוק בלבד.
- **זהירות:** לא לעדכן ב-`separate()` שורה שהטרנזקציה הגדולה כבר נעלה. החיבור הנפרד יחכה לגדולה והגדולה מחכה לו. עם `lock_timeout` (9.5) תקבלו `QueryTimeoutError` במקום המתנה אינסופית.

### 9.5 הגבלות זמן לכל טרנזקציה (PostgreSQL)

```python
ConnectionConfig(
    name="main", kind=DatabaseKind.POSTGRESQL, nodes=[...],
    statement_timeout_seconds=30,             # שאילתה אחת לא תרוץ יותר מ-30 שניות
    lock_timeout_seconds=5,                   # המתנה לנעילה עד 5 שניות
    idle_in_transaction_timeout_seconds=60,   # טרנזקציה פתוחה שלא עושה כלום
)
```

הערכים נקבעים בתחילת **כל** טרנזקציה (כמו `SET LOCAL`), ולא נשארים על החיבור אחרי שהוא חוזר ל-Pool. שאילתה שעוברת את הזמן נעצרת ומגיעה כ-`QueryTimeoutError`:

```python
from krossdb.core.exceptions import QueryTimeoutError

try:
    report = await reports.find_many(...)
except QueryTimeoutError:
    raise HTTPException(503, "המסד עמוס, נסו שוב")
```

`QueryTimeoutError` היא `QueryError`: היא לא פותחת את ה-Circuit Breaker ולא גורמת לניסיונות חוזרים. בכל מסד אחר מלבד PostgreSQL ההגדרות האלה נדחות כבר בטעינת ההגדרות.

### 9.6 בטיחות במקביליות

החיבור לטרנזקציה נשמר ב-`contextvars`, כלומר לכל משימת asyncio (לכל בקשה) יש טרנזקציה משלה. שתי בקשות שרצות במקביל על אותו adapter לא מתערבבות.

אפשר לבדוק אם אתה בתוך Unit of Work: `adapter.in_unit_of_work`.

### 9.7 SQL ישיר בתוך אותה טרנזקציה

```python
from sqlalchemy import text

async with SQLAlchemyUnitOfWork(adapter) as uow:
    await orders.create(order)
    async with adapter.acquire() as session:
        await session.execute(text("UPDATE stats SET n = n + 1"))
    await uow.commit()
```

מחוץ ל-Unit of Work, `adapter.acquire()` פותח session שעושה commit ביציאה תקינה ו-rollback בשגיאה. לקריאה בלבד אפשר לבקש Replica:

```python
from krossdb import RoutingRole
async with adapter.acquire(role=RoutingRole.REPLICA) as session:
    rows = (await session.execute(text("SELECT ..."))).mappings().all()
```

### 9.6 מה לא נכלל

- Unit of Work עובד עם adapter **אחד**. אין טרנזקציה מבוזרת בין PostgreSQL ל-MongoDB. לזה משתמשים ב-Outbox (פרק 13).
- בתוך Unit of Work **אין ניסיונות חוזרים**: פקודה שנכשלה כבר שברה את הטרנזקציה, וצריך להתחיל מחדש.

---

## 10. טיפול בשגיאות

### 10.1 ההיררכיה

```
KrossDBError
├── ConnectionError_
│   └── ConnectionTimeoutError
├── CircuitBreakerOpenError
├── HealthCheckFailedError
├── QueryError
│   ├── QueryTimeoutError          (statement_timeout / lock_timeout, 9.5)
│   └── IntegrityViolationError
│       └── DuplicateRecordError
├── RecordNotFoundError            (.entity, .identifier)
├── ValidationError_
├── SerializationError
├── TransactionError
│   ├── TransactionAlreadyActiveError
│   ├── NoActiveTransactionError
│   └── DeadlockDetectedError
├── AuthenticationError
├── AuthorizationError
├── ConfigurationError
├── TenantContextMissingError
├── CrossTenantAccessError
├── TimeoutError_
├── UnsupportedOperationError
├── IdempotencyConflictError
├── CacheError
└── BulkOperationError             (.failures, .succeeded)
```

שים לב לקו התחתון בסוף `ConnectionError_`, `ValidationError_`, `TimeoutError_`: זה כדי לא להתנגש בשמות המובנים של Python.

### 10.2 ייבוא

```python
from krossdb import KrossDBError, RecordNotFoundError
from krossdb.core.exceptions import (
    DuplicateRecordError, IntegrityViolationError, ValidationError_,
    CircuitBreakerOpenError, ConnectionError_, IdempotencyConflictError,
)
```

### 10.3 כל שגיאה נושאת מידע

```python
try:
    await repo.create(Widget(name="gizmo"))
except DuplicateRecordError as exc:
    exc.message   # טקסט
    exc.cause     # שגיאת הדרייבר המקורית (לדיבאג)
    exc.context   # dict, למשל {"table": "widgets", "op": "create", ...}
```

### 10.4 מיפוי מומלץ לקודי HTTP

| שגיאה | קוד HTTP מתאים |
|---|---|
| `RecordNotFoundError` | 404 |
| `DuplicateRecordError`, `IdempotencyConflictError` | 409 |
| `ValidationError_` | 400 / 422 |
| `CrossTenantAccessError` | 403 |
| `CircuitBreakerOpenError`, `ConnectionError_`, `TimeoutError_` | 503 |
| כל `KrossDBError` אחר | 500 |

---

## 11. בקשות "בדיוק פעם אחת" (Idempotency)

הבעיה: לקוח שולח "צור הזמנה", החיבור נופל, והוא שולח שוב. בלי הגנה, נוצרות שתי הזמנות.

הפתרון: הלקוח שולח מפתח ייחודי לבקשה (למשל בכותרת `Idempotency-Key`), והשרת זוכר מה הוחזר עבורו.

### 11.1 `SQLAlchemyIdempotencyStore` (מומלץ למסד SQL)

הרישום נשמר בטבלה **באותה טרנזקציה** של הפעולה העסקית. או ששניהם נשמרים, או אף אחד.

```python
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore

# מוסיף ל-metadata את הטבלה krossdb_idempotency (צור אותה יחד עם שאר הטבלאות)
idempotency = SQLAlchemyIdempotencyStore(adapter, metadata=metadata)

async def create_order(request: CreateOrder, key: str, user_id: str) -> Order:
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        order = await idempotency.run(
            key,                              # מפתח הבקשה
            request.model_dump(mode="json"),  # תוכן הבקשה (נשמרת טביעת אצבע SHA-256)
            lambda: orders.create(Order(**request.model_dump())),  # הפעולה עצמה
            Order,                            # סוג התוצאה
            scope=f"user:{user_id}",          # מרחב מפתחות (ברירת מחדל "default")
        )
        await uow.commit()
    return order
```

התנהגות:

| מצב | תוצאה |
|---|---|
| מפתח חדש | הפעולה רצה, התוצאה נשמרת |
| אותו מפתח + אותו תוכן | מוחזרת התוצאה השמורה, הפעולה **לא** רצה שוב |
| אותו מפתח + תוכן אחר | `IdempotencyConflictError` |
| שתי בקשות זהות במקביל | השנייה ממתינה לראשונה ומחזירה את התוצאה שלה |
| הראשונה נכשלה (rollback) | המפתח שוב פנוי |
| קריאה מחוץ ל-Unit of Work | `NoActiveTransactionError` |

מבנה הטבלה (אם אתה מגדיר אותה בעצמך): `scope` + `idempotency_key` (מפתח ראשי משותף), `fingerprint`, `response` (JSON), `created_at`. אפשר גם `idempotency_table(metadata, name="my_table")` ולהעביר `table=`.

> הטבלה לא מתנקה מעצמה. מומלץ ג'וב תקופתי שמוחק שורות ישנות לפי `created_at`.

### 11.2 `IdempotencyManager` (מבוסס מטמון)

למסדים שאינם SQL (Mongo, Qdrant). שומר במטמון (Redis) אחרי הפעולה:

```python
from krossdb.core.idempotency import IdempotencyManager

manager = IdempotencyManager(cache, ttl_seconds=86_400, namespace="idem")
result = await manager.run(key, payload, lambda: repo.create(entity), Widget)
```

חסרונות לעומת 11.1: הנעילה רק בתוך תהליך אחד, ואם התהליך קורס בין הפעולה לשמירה במטמון, ניסיון חוזר יריץ שוב.

---

## 12. מספור רץ לפי הורה

לשורות הזמנה 1, 2, 3…, מספרי חשבונית לפי שנה, וכו'. `MAX + 1` רגיל נשבר כששתי בקשות רצות במקביל. `allocate_next_number` נועל עד סוף הטרנזקציה.

```python
from krossdb.uow.numbering import allocate_next_number

async with SQLAlchemyUnitOfWork(adapter) as uow:
    line_no = await allocate_next_number(
        adapter, order_lines_table, "line_no",
        scope={"order_id": order.id},     # לפי מה סופרים (אפשר כמה עמודות)
        start=1,                          # המספר הראשון (ברירת מחדל 1)
    )
    await lines.create(OrderLine(order_id=order.id, line_no=line_no))
    await uow.commit()
```

דוגמה עם כמה עמודות:

```python
n = await allocate_next_number(adapter, invoices, "number",
                               scope={"company_id": cid, "year": 2026})
```

פרטים:

- **PostgreSQL:** נעילת advisory לכל הורה. הורים שונים לא מחכים זה לזה.
- **SQLite:** נעילת הכתיבה של כל המסד (כל ההקצאות ממתינות בתור). קרא לפונקציה **לפני** כל קריאה אחרת בטרנזקציה, אחרת תקבל "database is locked".
- **MySQL ואחרים:** `UnsupportedOperationError`.
- חובה בתוך Unit of Work.
- עמודת מספר מסוג טקסט נתמכת (מושווית כמספר).
- מחיקת השורה עם המספר הגבוה ביותר משחררת את המספר שלה לשימוש חוזר. מחיקה באמצע לא.
- מומלץ להוסיף גם אילוץ ייחודי על `(order_id, line_no)` כרשת ביטחון.

---

## 13. אירועים ו-Outbox

### 13.1 הגדרת אירוע

```python
from uuid import UUID
from krossdb import DomainEvent

class OrderPlaced(DomainEvent):
    order_id: UUID
    total_cents: int
```

לכל אירוע אוטומטית: `event_id`, `occurred_at`, `correlation_id`, `tenant_id`, ו-`event_type` (שם המחלקה).

### 13.2 למה Outbox

אם שומרים הזמנה ואז שולחים הודעה לתור (RabbitMQ/Kafka), אחד מהם עלול להיכשל אחרי שהשני הצליח. Outbox פותר זאת: האירוע נכתב **לטבלה באותה טרנזקציה** של ההזמנה, ותהליך נפרד (Relay) שולח אותו אחר כך.

### 13.3 טבלת ה-Outbox

```python
from sqlalchemy import JSON, Column, DateTime, Integer, String, Table

outbox_table = Table(
    "outbox", metadata,
    Column("id", String(36), primary_key=True),
    Column("event_type", String(200), nullable=False),
    Column("payload", JSON, nullable=False),        # או Text: יישמר כמחרוזת JSON
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("published_at", DateTime(timezone=True), nullable=True),
    Column("attempts", Integer, nullable=False, default=0),
)
```

### 13.4 כתיבת אירועים

```python
from krossdb.events.outbox import SQLAlchemyOutboxStore

store = SQLAlchemyOutboxStore(adapter, outbox_table)

async with SQLAlchemyUnitOfWork(adapter, outbox_store=store) as uow:
    await orders.create(order)
    uow.register_event(OrderPlaced(order_id=order.id, total_cents=1999))
    await uow.commit()     # ההזמנה והאירוע נשמרים יחד
```

- ה-store חייב להשתמש **באותו adapter** כמו ה-Unit of Work (אחרת `ValueError`).
- רישום אירוע ב-Unit of Work **בלי** outbox_store → שגיאה ב-commit (הספריה לא "מעלימה" אירועים בשקט).

### 13.5 שליחת האירועים (Relay)

```python
import asyncio
from krossdb.events.relay import OutboxRelay

async def send_to_broker(record):              # חייב לזרוק שגיאה אם השליחה נכשלה
    await broker.publish(record.event_type, record.payload, message_id=str(record.id))

relay = OutboxRelay(store, send_to_broker, batch_size=100, max_attempts=10)

# אפשרות א: לולאה קבועה
shutdown = asyncio.Event()
await relay.run(poll_interval_seconds=1.0, stop=shutdown)

# אפשרות ב: סבב אחד (מתוזמן, cron וכו')
sent = await relay.run_once()
```

- כל אצווה נתפסת ב-`SELECT ... FOR UPDATE SKIP LOCKED` (ב-PostgreSQL/MySQL 8), כך שאפשר להריץ כמה Relays במקביל.
- המסירה היא **לפחות פעם אחת**: הצרכן צריך לזהות כפילויות לפי `record.id`.
- רשומה שנכשלה `max_attempts` פעמים נשארת בטבלה, לא מפורסמת, לבדיקה ידנית.

### 13.6 Dispatcher בתוך התהליך

לאירועים פנימיים בלי תור חיצוני:

```python
from krossdb.events.dispatcher import InMemoryEventDispatcher

dispatcher = InMemoryEventDispatcher()

async def on_order_placed(event: OrderPlaced) -> None:
    ...

dispatcher.subscribe(OrderPlaced, on_order_placed)
await dispatcher.publish(OrderPlaced(order_id=oid, total_cents=100))
```

לבדיקות יש גם `InMemoryOutboxStore` (מ-`krossdb.events.outbox`).

---

## 14. ריבוי לקוחות (Multi-tenancy)

כשכמה לקוחות (חברות, ארגונים) חולקים את אותן טבלאות, `TenantScopedRepository` מוודא שכל לקוח רואה ונוגע רק בשורות שלו.

```python
from krossdb import tenant_scope
from krossdb.multitenancy.context import TenantScopedRepository

widgets = TenantScopedRepository(SQLAlchemyRepository(adapter, widgets_table, Widget))

with tenant_scope("acme"):
    w = await widgets.create(Widget(name="a"))   # tenant_id="acme" נכתב אוטומטית
    page = await widgets.find()                  # רק של acme

with tenant_scope("globex"):
    await widgets.get_by_id(w.id)                # None (לא "אסור", פשוט "לא נמצא")
    await widgets.count()                        # 0
```

כללים:

- המודל חייב שדה `tenant_id` (קיים ב-`Entity`), והטבלה חייבת עמודה כזו.
- קריאה בלי `tenant_scope` → `TenantContextMissingError`.
- כל קריאה מסוננת לפי הלקוח הפעיל.
- כל עדכון/מחיקה כוללים `tenant_id = ?` **בתוך אותה שאילתה**, בלי מרוץ.
- רשומה של לקוח אחר מחזירה "לא נמצא" ולא שגיאת הרשאה, כדי לא לחשוף שהיא קיימת.
- יצירה עם `tenant_id` של לקוח אחר, או עדכון שמנסה לשנות `tenant_id` → `CrossTenantAccessError`.

שימוש טיפוסי ב-middleware של שרת ווב:

```python
@app.middleware("http")
async def bind_tenant(request, call_next):
    tenant = request.headers["X-Tenant-Id"]      # או מתוך ה-JWT
    with tenant_scope(tenant):
        return await call_next(request)
```

`tenant_scope` מבוסס `contextvars` ולכן נשמר לאורך כל שרשרת ה-`await` של הבקשה. מזהה הלקוח הפעיל: `get_tenant_id()` מ-`krossdb.core.context`.

---

## 15. סכימה הצהרתית ב-YAML/JSON

במקום לכתוב `Table(...)` בקוד, אפשר לתאר את הטבלאות בקובץ.

### 15.1 דוגמה מלאה

```yaml
# schema.yaml
tables:
  - name: suppliers
    columns:
      - {name: id,         type: uuid,     primary_key: true}
      - {name: name,       type: string,   length: 120, required: true, unique: true}
      - {name: created_at, type: datetime, required: true, default: now}

  - name: widgets
    columns:
      - {name: id,          type: uuid,    primary_key: true}
      - {name: supplier_id, type: uuid,    required: true}
      - {name: group_id,    type: integer, required: true}
      - {name: code,        type: string,  length: 20, required: true}
      - {name: price,       type: numeric, precision: 12, scale: 2, default: 0}
      - {name: meta,        type: jsonb}
    foreign_keys:
      - columns: [supplier_id]
        ref_table: suppliers
        ref_columns: [id]
        on_delete: CASCADE
    indexes:
      - columns: [supplier_id]
    unique_constraints:
      - name: uq_widgets_group_code
        columns: [group_id, code]
```

### 15.2 סוגי עמודות

| `type` | PostgreSQL | הערות |
|---|---|---|
| `string` | VARCHAR(n) | `length`, ברירת מחדל 255 |
| `text` | TEXT | |
| `integer` | INTEGER | |
| `bigint` | BIGINT | |
| `float` | FLOAT | |
| `numeric` | NUMERIC(p,s) | `precision`, `scale` |
| `boolean` | BOOLEAN | |
| `date` | DATE | |
| `datetime` | TIMESTAMP WITH TIME ZONE | `timezone: false` לביטול |
| `uuid` | UUID | |
| `json` | JSON | |
| `jsonb` | JSONB | ב-MySQL/SQLite הופך ל-JSON |
| `binary` | BYTEA / BLOB | |

### 15.3 שדות לכל עמודה

| שדה | משמעות |
|---|---|
| `name`, `type` | חובה |
| `required: true` | NOT NULL |
| `primary_key: true` | מפתח ראשי (אפשר כמה עמודות = מפתח מורכב) |
| `unique: true` | ייחודי |
| `default` | ברירת מחדל בצד השרת. `now` בעמודת datetime = CURRENT_TIMESTAMP |
| `length` / `precision` / `scale` / `timezone` | לפי הסוג |

שדה לא מוכר (למשל שגיאת כתיב `requird`) → שגיאה מיידית. זה מכוון: אילוץ לא ייעלם בשקט.

### 15.4 שימוש מהקוד

המודל צריך להתאים בדיוק לעמודות של הטבלה ב-YAML. הטבלה `widgets` שב-15.1 אינה כוללת את עמודות `Entity` (`tenant_id`, `created_at`, `updated_at`, `version`), ולכן כאן המודל יורש מ-`BaseModel` רגיל ולא מ-`Entity`:

```python
import uuid
from decimal import Decimal
from pydantic import BaseModel, ConfigDict
from krossdb.schema import build_metadata, load_schema_config

class CatalogWidget(BaseModel):          # בדיוק העמודות של widgets ב-15.1
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    supplier_id: uuid.UUID
    group_id: int
    code: str
    price: Decimal = Decimal("0")
    meta: dict | None = None

metadata = build_metadata(load_schema_config("schema.yaml"))
widgets_table = metadata.tables["widgets"]
repo = SQLAlchemyRepository(adapter, widgets_table, CatalogWidget)
```

כדי להשתמש במודל שיורש מ-`Entity` (כמו `Widget` מפרק 5), מוסיפים לטבלה ב-YAML גם את העמודות `tenant_id`, `created_at`, `updated_at` ו-`version`.

### 15.5 פורמט "רשימת מקטעים" (db_config.json של Amandex)

krossdb קוראת גם את הפורמט הישן של Amandex: מערך JSON של מקטעים, עם סוגי SQL כטקסט, כולל פונקציות וטריגרים:

```json
[
  {"tables": [
    {"name": "orders", "columns": [
      {"name": "id",        "type": "UUID",                   "required": true, "primarykey": true},
      {"name": "total",     "type": "NUMERIC(12,2) DEFAULT 0", "required": true},
      {"name": "closed_at", "type": "TIMESTAMP"}
    ]}
  ]},
  {"fk":      [{"PK": {"table": "suppliers", "column": "id"}, "FK": {"table": "orders", "column": "supplier_id"}}]},
  {"unique":  [{"table": "suppliers", "columns": ["name"]}]},
  {"indexes": [{"table": "orders", "columns": ["supplier_id"]}]},
  {"functions": [{"name": "prevent_closed_order_update", "returns": "TRIGGER", "language": "PLPGSQL",
                  "tables": ["orders"], "body": "BEGIN ... END;"}]},
  {"triggers":  [{"name": "trg_prevent_closed_order_update", "table": "orders",
                  "timing": "BEFORE", "event": "UPDATE", "function": "prevent_closed_order_update"}]}
]
```

- `load_schema_config` מזהה אוטומטית שזה מערך וממיר לטבלאות, מפתחות זרים, אילוצים ואינדקסים, עם אותם שמות אילוצים (`fk_*`, `uq_*`, `ix_*`).
- פונקציות וטריגרים: רק PostgreSQL. `load_schema_routines(path)` מחזיר אותם כפקודות SQL, ו-`krossdb schema create --schema db_config.json` מריץ אותם באותה טרנזקציה עם הטבלאות.
- דוגמה מלאה: `examples/section-list-schema.json`.

---

## 16. מיגרציות (שינויי מבנה לאורך זמן)

התקנה: `pip install "krossdb[migrations,postgres]"` (או `sqlite`).

יש שלוש דרכים, ואפשר לשלב:

| דרך | מתאים ל |
|---|---|
| `schema plan` | לראות מה חסר במסד לעומת קובץ הסכימה, בלי לשנות כלום |
| `schema migrate` עם קובץ גרסאות (YAML/JSON) או תיקיית `.sql` | שינויים ממוספרים ומבוקרים. PostgreSQL ו-SQLite |
| Alembic | MySQL, או מי שכבר עובד עם Alembic |

### 16.1 תכנון (בדיקה בלבד)

```bash
krossdb schema plan --connection primary --schema schema.yaml --config krossdb.yaml
```

מדפיס JSON עם כל שינוי, ולכל אחד `automatic: true/false` וסיבה:

```json
{"operation": "AddColumnOp", "table": "widgets", "name": "supplier_id", "automatic": true, "reason": ""}
```

קוד יציאה: **0** = הכל אוטומטי או אין שינויים, **2** = יש שינויים שדורשים מיגרציה מפורשת, **1** = שגיאה. נוח ל-CI.

מה אוטומטי: טבלאות חדשות, עמודות חסרות, אינדקסים, מפתחות זרים, אילוצי UNIQUE.
מה **לא** אוטומטי (צריך מיגרציה מפורשת): שינוי סוג, ברירת מחדל, NULL/NOT NULL, שינוי שם, מחיקת עמודה. עמודה שהוסרה מהקובץ מדווחת כ"מחיקה חסומה" ולא נמחקת. טבלאות שלא מופיעות בקובץ לא נוגעים בהן. את קובץ ה-SQL לשינויים האלה `krossdb schema diff` כותב בשבילכם (16.7).

### 16.2 קובץ גרסאות (Manifest)

```yaml
# migrations.yaml
migrations:
  - version: 1
    name: create_widgets
    schema:
      tables:
        - name: widgets
          columns:
            - {name: id,   type: integer, primary_key: true}
            - {name: name, type: string,  required: true}

  - version: 2
    name: add_quantity
    schema:
      tables:
        - name: widgets
          columns:
            - {name: id,       type: integer, primary_key: true}
            - {name: name,     type: string,  required: true}
            - {name: quantity, type: integer, required: true, default: 0}

  - version: 3
    name: rename_widget_name
    dialect: postgresql
    sql:
      - ALTER TABLE widgets RENAME COLUMN name TO display_name
```

כללים חשובים:

- כל `schema` הוא **תמונה מלאה** של הטבלאות באותה גרסה, לא רק התוספת.
- **אסור לערוך או למחוק גרסה שכבר הורצה.** משנים רק על ידי הוספת גרסה חדשה. לכל גרסה נשמר checksum (SHA-256), ושינוי יתגלה.
- גרסה עם `sql` חייבת `dialect: postgresql` או `sqlite`. אין תרגום SQL בין מסדים.
- כל פריט ב-`sql` הוא **פקודה אחת**. פונקציית PL/pgSQL עם `;` בתוך `$$...$$` נחשבת פקודה אחת. טריגר כותבים בפריט נפרד.
- בתוך גרסה, ה-`sql` רץ לפני ה-`schema`. כך אפשר למלא נתונים (backfill) לפני שמוסיפים NOT NULL.
- **אסור** `BEGIN`, `COMMIT`, `ROLLBACK`, `PRAGMA` בגרסאות. ה-Runner מנהל את הטרנזקציה.

הרצה:

```bash
# מה ממתין (לא משנה כלום)
krossdb schema migrate --connection primary --manifest migrations.yaml --dry-run
# הרצה
krossdb schema migrate --connection primary --manifest migrations.yaml
# → Applied revisions: [1, 2, 3]
# הרצה חוזרת → Applied revisions: []
```

### 16.3 תיקייה של קבצי `.sql`

```
migrations/
  0001_create_widgets.sql
  0002_add_quantity.sql
  0003_widgets_updated_at_trigger.sql
```

```bash
krossdb schema migrate --connection primary --manifest migrations/
```

- המספר לפני הקו התחתון הראשון = הגרסה (`0002_` = 2), השאר = השם.
- קובץ יכול להכיל כמה פקודות מופרדות ב-`;` (`;` בתוך מחרוזות ובתוך `$$...$$` מטופל נכון).
- ה-dialect נלקח מהחיבור.
- שם קובץ לא תקין או מספר כפול → שגיאה (לא דילוג שקט).
- עריכת קובץ שכבר הורץ → שגיאת היסטוריה.

### 16.4 הבטחות

- **PostgreSQL:** כל הגרסאות הממתינות + ההיסטוריה בטרנזקציה **אחת**, עם נעילת advisory כך שרק תהליך אחד מריץ מיגרציות בכל רגע (גם כשכמה מופעים עולים יחד). כשל = הכל מתבטל. זמן המתנה לנעילה ברירת מחדל 30 שניות (`lock_timeout_ms`).
- **SQLite:** `BEGIN IMMEDIATE`. הוספת מפתח זר או UNIQUE לטבלה קיימת דורשת מיגרציית Alembic batch (ה-planner מסרב לבנות טבלה מחדש).
- **MySQL:** ה-Runner מסרב (MySQL עושה commit אוטומטי ל-DDL). השתמש ב-Alembic.
- ההיסטוריה נשמרת בטבלה `krossdb_schema_migrations` (גרסה, שם, checksum, זמן).
- אין "חזרה אחורה" אוטומטית. מבטלים שינוי על ידי גרסה חדשה.
- ה-Runner לעולם לא מוחק נתונים, לא מנחש שינויי שם, ולא מכניס נתוני התחלה.

### 16.5 מיגרציות מתוך הקוד (בעליית האפליקציה)

```python
from krossdb.migrations import MigrationRunner, load_migrations

runner = MigrationRunner(load_migrations("migrations/", dialect="postgresql"))

# async
applied = await runner.apply_async(async_engine)

# sync
from sqlalchemy import create_engine
engine = create_engine("postgresql+psycopg://...")
with engine.connect() as conn:      # חיבור "נקי", בלי begin() חיצוני
    applied = runner.apply(conn)
```

תצוגה בלבד: `runner.pending(conn)` או `plan_schema(conn, metadata)`.

### 16.6 הקמה אוטומטית בעליית האתר: `bootstrap`

הדרך הפשוטה ביותר: קריאה אחת בעליית האתר. אם המסד לא קיים, הוא נוצר. אחר כך הטבלאות, הפונקציות והטריגרים, ובסוף קובצי ה-SQL שעוד לא רצו.

```python
from contextlib import asynccontextmanager
from krossdb.migrations import bootstrap

@asynccontextmanager
async def lifespan(app):
    result = await bootstrap(
        "postgresql+asyncpg://app:secret@db/shop",
        schema="schema.json",          # הטבלאות (YAML/JSON, כולל פורמט db_config.json)
        migrations="migrations/",      # תיקיית NNNN_name.sql (לא חובה)
        create_database=True,          # אם shop לא קיים, ייצור אותו
    )
    await factory.connect_all()
    yield
    await factory.disconnect_all()
```

או מהשורה, למשל בשלב ה-deploy:

```bash
krossdb schema bootstrap --connection main --schema schema.json \
    --manifest migrations/ --create-database
```

| מצב | מה `bootstrap` עושה |
|---|---|
| המסד לא קיים | יוצר אותו (PostgreSQL: `CREATE DATABASE`, SQLite: הקובץ) |
| טבלה או עמודה חדשה בקובץ | מוסיף |
| אינדקס, מפתח זר, UNIQUE חדשים | מוסיף |
| טבלה שהוסרה מהקובץ | לא נוגע. הטבלה והנתונים נשארים |
| עמודה שהוסרה, שינוי סוג או שינוי שם | מדלג ומחזיר ב-`result.skipped_changes`. הנתונים נשארים |
| קובצי SQL חדשים | מריץ פעם אחת |
| הרצה שנייה בלי שינוי | לא עושה כלום |

הכל רץ תחת נעילה, כך ששני מופעים שעולים יחד לא מתנגשים. התוצאה: `database_created`, `schema_changes`, `skipped_changes`, `routines`, `applied_versions`.

כשה-manifest הוא קובץ YAML עם תמונות `schema` לכל גרסה (16.2), `bootstrap` מריץ קודם את הגרסאות ורק אחר כך את קובץ הסכימה העדכני.

### 16.7 שינוי ומחיקה: `schema diff` (כמו `dotnet ef migrations add`)

משנים את `schema.json`, ומריצים:

```bash
krossdb schema diff --connection main --schema schema.json --migrations migrations/ \
    --name types --rename customers.tel=phone
# Wrote migrations/0005_types.sql
```

הפקודה משווה את הקובץ למסד החי וכותבת את הקובץ הממוספר הבא. **שום דבר לא רץ** עד ה-`bootstrap` הבא, כך שאפשר לקרוא ולערוך:

```sql
-- WARNING: customers.name: VARCHAR(50) -> VARCHAR(30) is shorter; longer values make the migration fail
ALTER TABLE customers ALTER COLUMN name TYPE VARCHAR(30) USING name::VARCHAR(30);

-- WARNING: customers.qty: VARCHAR(10) -> INTEGER converts every value; ...
ALTER TABLE customers ALTER COLUMN qty TYPE INTEGER USING qty::INTEGER;

ALTER TABLE customers DROP COLUMN IF EXISTS phone;
ALTER TABLE customers RENAME COLUMN tel TO phone;
```

| שינוי בקובץ | מה נכתב |
|---|---|
| שינוי סוג | `ALTER COLUMN ... TYPE` (ב-PostgreSQL עם `USING`), עם WARNING אם ערכים עלולים להיחתך או להיכשל בהמרה |
| שינוי שם (`--rename table.old=new`) | `RENAME COLUMN`. הנתונים עוברים לשם החדש |
| שינוי שם בלי `--rename` | הפקודה רואה עמודה ישנה ועמודה חדשה, ומציעה את `--rename` בהערה |
| אינדקס שהשתנה באותו שם | `DROP INDEX` ואחריו `CREATE INDEX` |
| עמודה, אינדקס או אילוץ שהוסרו | רק עם `--include-drops`, ועם WARNING "deletes column ... and all its data". בלי הדגל: הערה בלבד |
| טבלה שהוסרה | לעולם לא נמחקת |

- בלי `--migrations` ה-SQL מודפס למסך ולא נכתב קובץ.
- אם בתיקייה יש קובץ שעוד לא רץ על המסד, הפקודה מסרבת (ההשוואה לא תהיה נכונה). מריצים `bootstrap`, או מוחקים את הקובץ שעוד לא הועלה ומייצרים מחדש.
- מתוך Python: `diff_sql(connection, metadata, include_drops=..., renames={("customers", "tel"): "phone"})`.

### 16.8 קליטת מסד קיים: `schema adopt`

מסד שכלי אחר כבר הריץ עליו קובצי SQL ורשם אותם בטבלה משלו (למשל `schema_migrations` עם עמודות `version` ו-`name`). פעם אחת:

```bash
krossdb schema adopt --connection main --manifest migrations/
# Adopted revisions: [1, 2, 3]
```

הפקודה מעתיקה את הרישום ל-`krossdb_schema_migrations` **בלי להריץ** אף קובץ. מכאן `bootstrap` ממשיך מהקובץ הבא. היא מסרבת אם כבר יש היסטוריה של krossdb, אם רשומה גרסה שאין בתיקייה, אם הגרסאות אינן הראשונות ברצף, או אם שם קובץ שונה. שמות אחרים: `--legacy-table`, `--version-column`, `--name-column` (`''` מדלג על בדיקת השם).

### 16.9 Alembic

```bash
pip install "krossdb[migrations]"
krossdb schema init-migrations --connection primary --metadata myapp.db:metadata
alembic revision --autogenerate -m "add orders"
alembic upgrade head
```

הפקודה יוצרת `alembic.ini` ו-`alembic/` שקוראים את כתובת המסד מ-`krossdb.yaml` (ממירים אוטומטית את הדרייבר ה-async לגרסה sync). `--force` דורס קבצים קיימים, `--directory` לבחירת תיקייה.

---

## 17. שורת הפקודה (CLI)

| פקודה | מה היא עושה |
|---|---|
| `krossdb version` | מדפיס גרסה |
| `krossdb init [-o krossdb.yaml] [--force]` | יוצר קובץ הגדרות התחלתי |
| `krossdb health [-c krossdb.yaml]` | מתחבר לכל המסדים ומדווח (למשל `primary: healthy (1.9ms)`) |
| `krossdb schema create --connection X --schema schema.yaml` | יוצר טבלאות מקובץ סכימה (כולל פונקציות/טריגרים מפורמט Amandex) |
| `krossdb schema create --connection X --metadata myapp.db:metadata` | יוצר טבלאות מ-MetaData בקוד |
| `krossdb schema plan --connection X --schema schema.yaml` | השוואה בלבד, JSON, קוד יציאה 0/1/2 |
| `krossdb schema migrate --connection X --manifest migrations.yaml [--dry-run]` | מריץ גרסאות ממוספרות |
| `krossdb schema migrate --connection X --manifest migrations/` | מריץ תיקיית `.sql` |
| `krossdb schema bootstrap --connection X --schema s.json --manifest migrations/ [--create-database]` | יוצר מסד אם חסר, טבלאות, פונקציות וקובצי SQL (16.6) |
| `krossdb schema diff --connection X --schema s.json --migrations migrations/ [--rename t.old=new] [--include-drops]` | כותב קובץ SQL לשינוי סוג, שינוי שם ומחיקה (16.7) |
| `krossdb schema adopt --connection X --manifest migrations/` | קליטת מסד שכלי אחר כבר יצר (16.8) |
| `krossdb schema init-migrations --connection X --metadata mod:attr` | פרויקט Alembic מוכן |

לכל פקודה: `-c` / `--config` לנתיב קובץ ההגדרות (ברירת מחדל `krossdb.yaml`), ו-`--help` לעזרה.

`schema create` מקבל **בדיוק אחד** מ-`--schema` או `--metadata`.

---

## 18. מטמון (Redis)

```python
from redis.asyncio import Redis
from krossdb.cache.redis_cache import RedisCache
from krossdb.interfaces.cache import cache_aside, invalidate

cache = RedisCache(Redis.from_url("redis://localhost:6379/0"), key_prefix="myapp")

# קריאה דרך המטמון: אם קיים מחזיר משם, אחרת טוען מהמסד ושומר
widget = await cache_aside(
    cache, f"widget:{wid}",
    lambda: repo.get_by_id_or_raise(wid),
    Widget,
    ttl_seconds=300,
)

# אחרי עדכון, לבטל את הערך הישן
await repo.update(wid, {"quantity": 3})
await invalidate(cache, f"widget:{wid}")

# ניקוי כל המפתחות תחת קידומת
await cache.clear_prefix("widget:")
```

- צור את ה-Redis client **בלי** `decode_responses=True`.
- שגיאות Redis מתורגמות (`CacheError`, `ConnectionError_` וכו').
- אפשר לממש מטמון אחר על ידי ירושה מ-`AbstractCache` (מתודות: `get`, `set`, `delete`, `exists`, `clear_prefix`).

---

## 19. MongoDB

```python
from krossdb.repositories.document_repository import MongoDBRepository

mongo_cfg = ConnectionConfig(
    name="docs",
    kind=DatabaseKind.MONGODB,
    nodes=[NodeConfig(dsn="mongodb://user:pass@localhost:27017/appdb")],
)

async with DatabaseFactory([mongo_cfg]) as factory:
    adapter = factory.get("docs")
    notes = MongoDBRepository(adapter, "notes", Note)   # שם האוסף, המודל
    await notes.create(Note(title="hello"))
    page = await notes.find([FieldFilter(field="title", operator=Operator.CONTAINS, value="hel")])
```

- אותו ממשק בדיוק כמו ב-SQL (כולל `FieldFilter`, מיון, דפדוף, bulk).
- ה-DSN חייב לכלול שם מסד (`/appdb`).
- `id_field="..."` אם שדה המזהה במודל שונה מ-`id`.
- אין `SQLAlchemyUnitOfWork` ל-Mongo.
- גישה ישירה לאובייקט המסד של Motor: `async with adapter.acquire() as db: await db["notes"].create_index("title")`.

---

## 20. Qdrant (מסד וקטורי)

המודל חייב שדה `id` ושדה `vector: list[float]`. כל השאר נשמר כ-payload.

```python
from uuid import UUID, uuid4
from pydantic import BaseModel, Field
from krossdb.repositories.vector_repository import QdrantRepository

class Doc(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    vector: list[float]
    title: str
    lang: str

qdrant_cfg = ConnectionConfig(name="vectors", kind=DatabaseKind.QDRANT,
                              nodes=[NodeConfig(dsn="http://localhost:6333")])

async with DatabaseFactory([qdrant_cfg]) as factory:
    docs = QdrantRepository(factory.get("vectors"), "docs", Doc)
    await docs.create(Doc(vector=[0.1, 0.2, 0.3], title="intro", lang="he"))

    # חיפוש דמיון: מחזיר (מודל, ציון) לפי רלוונטיות
    hits = await docs.search([0.1, 0.2, 0.29], limit=5,
                             criteria=[FieldFilter(field="lang", value="he")])
    for doc, score in hits:
        print(doc.title, score)
```

- את האוסף (collection) עצמו, עם גודל הווקטור ומדד המרחק, יוצרים מראש דרך ה-client: `async with adapter.acquire() as client: await client.create_collection(...)`.
- `search` קיים רק ב-`QdrantRepository`.

---

## 21. עמידות: ניסיונות חוזרים ו-Circuit Breaker

### 21.1 מה קורה אוטומטית

| מנגנון | על מה | מתי |
|---|---|---|
| ניסיונות חוזרים (Retry) | **קריאות** של repository (`get_by_id`, `find`, `count`) | רק על שגיאות תשתית: `ConnectionError_`, `ConnectionTimeoutError`, `TimeoutError_`, `DeadlockDetectedError` |
| Circuit Breaker | כל `acquire()` לכל שרת | נספרות רק שגיאות תשתית (חיבור/זמן). שגיאת כפילות לא "מקפיצה" אותו |

**כתיבות לא חוזרות אוטומטית** (כדי לא ליצור כפילויות), וגם שום דבר בתוך Unit of Work.

### 21.2 מצבי ה-Circuit Breaker

```
CLOSED ──(failure_threshold כשלים)──► OPEN ──(recovery_timeout)──► HALF_OPEN
   ▲                                                                    │
   └──────────────────────(קריאת ניסיון הצליחה)─────────────────────────┘
```

במצב OPEN כל קריאה נכשלת מיד עם `CircuitBreakerOpenError`, בלי לחכות ל-timeout. קריאה ל-Replica עם מפסק פתוח עוברת ל-Master.

### 21.3 שימוש ידני

```python
from krossdb.resilience.retry import with_retry
from krossdb.resilience.circuit_breaker import CircuitBreaker
from krossdb import RetryConfig, CircuitBreakerConfig

result = await with_retry(lambda: call_external(), config=RetryConfig(max_attempts=3),
                          operation_name="external.call")

breaker = CircuitBreaker("payments", CircuitBreakerConfig(failure_threshold=3))
result = await breaker.call(lambda: call_payments())
```

---

## 22. לוגים, מזהה בקשה, מדדים ומעקב

### 22.1 לוגים

```python
import logging
from krossdb import configure_logging, get_logger

configure_logging(json_output=True, level=logging.INFO)   # JSON לסביבת אמת
configure_logging(json_output=False)                       # קריא לפיתוח

log = get_logger("myapp.orders")
log.info("order.created", order_id=str(order.id))
```

כל רשומת לוג מקבלת אוטומטית `correlation_id` ו-`tenant_id`. **הסתרה אוטומטית:** מפתחות כמו password, secret, token, api_key, authorization, וגם כתובות מייל ומספרי כרטיס אשראי בתוך טקסט, מוחלפים ב-`***REDACTED***`.

### 22.2 מזהה בקשה (Correlation ID)

```python
from krossdb import correlation_scope, get_correlation_id

with correlation_scope(request.headers.get("X-Request-Id")):   # None = ייווצר חדש
    ...   # כל לוג, אירוע ו-span כאן יישאו את אותו מזהה
```

### 22.3 מדדים ו-Tracing (OpenTelemetry)

```python
from krossdb.observability.metrics import track_latency
from krossdb.observability.tracing import traced_operation

async with track_latency("orders.checkout", adapter="postgres"):
    ...    # נמדד: כמות, זמן (ms), שגיאות

async with traced_operation("orders.checkout", table="orders"):
    ...    # span עם krossdb.correlation_id
```

לייצוא בפועל: `pip install "krossdb[otel-exporters]"` והגדרת exporter רגילה של OpenTelemetry.

### 22.4 Audit (תיעוד שינויים)

```python
from krossdb.observability.audit import AuditTrailRecorder, LoggingAuditSink

audit = AuditTrailRecorder(LoggingAuditSink(), actor="system")
await audit.record(entity_type="Order", entity_id=order.id, action="update",
                   before=old.model_dump(mode="json"), after=new.model_dump(mode="json"),
                   actor=user_id)
```

`tenant_id` ו-`correlation_id` נמלאים אוטומטית. לשמירה במסד, רשת מ-`AbstractAuditSink` וממש `record(entry)`.

### 22.5 הגדרות כלליות ממשתני סביבה

`KrossDBSettings` קורא משתנים עם קידומת `KROSSDB_`:

```bash
KROSSDB_ENVIRONMENT=production
KROSSDB_LOG_LEVEL=INFO
KROSSDB_JSON_LOGGING=true
KROSSDB_ENABLE_TRACING=true
KROSSDB_OTEL_EXPORTER_ENDPOINT=http://otel:4317
KROSSDB_DEFAULT_CACHE_TTL_SECONDS=300
KROSSDB_AUDIT_TRAIL_ENABLED=true
```

```python
from krossdb import KrossDBSettings
settings = KrossDBSettings()
```

---

## 23. דוגמה מלאה: שירות הזמנות

הדוגמה משלבת: הגדרה, טבלאות, Unit of Work, idempotency, מספור שורות, outbox ו-tenants. היא רצה כמו שהיא מול SQLite (`pip install "krossdb[sqlite]"`).

```python
import asyncio
import uuid

from sqlalchemy import (JSON, Column, DateTime, Integer, MetaData, String, Table,
                        UniqueConstraint, Uuid)

from krossdb import (ConnectionConfig, DatabaseFactory, DatabaseKind, DomainEvent, Entity,
                     NodeConfig, RoutingRole, SortSpec, configure_logging, tenant_scope)
from krossdb.core.context import get_tenant_id
from krossdb.core.exceptions import IdempotencyConflictError
from krossdb.events.outbox import SQLAlchemyOutboxStore
from krossdb.events.relay import OutboxRelay
from krossdb.multitenancy.context import TenantScopedRepository
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore
from krossdb.uow.numbering import allocate_next_number
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

# ---------- מודלים ----------
class Order(Entity):
    customer: str

class OrderLine(Entity):
    order_id: uuid.UUID
    line_no: int
    sku: str
    qty: int

class OrderPlaced(DomainEvent):
    order_id: uuid.UUID

# ---------- טבלאות ----------
metadata = MetaData()

def entity_columns():
    return [Column("id", Uuid, primary_key=True), Column("tenant_id", String(64)),
            Column("created_at", DateTime(timezone=True)),
            Column("updated_at", DateTime(timezone=True)), Column("version", Integer)]

orders_t = Table("orders", metadata, *entity_columns(), Column("customer", String(100)))
lines_t = Table("order_lines", metadata, *entity_columns(),
                Column("order_id", Uuid), Column("line_no", Integer),
                Column("sku", String(50)), Column("qty", Integer),
                UniqueConstraint("order_id", "line_no"))
outbox_t = Table("outbox", metadata,
                 Column("id", String(36), primary_key=True), Column("event_type", String(200)),
                 Column("payload", JSON), Column("created_at", DateTime(timezone=True)),
                 Column("published_at", DateTime(timezone=True), nullable=True),
                 Column("attempts", Integer))

# ---------- שירות ----------
class OrderService:
    def __init__(self, adapter):
        self.adapter = adapter
        self.orders = TenantScopedRepository(SQLAlchemyRepository(adapter, orders_t, Order))
        self.lines = TenantScopedRepository(SQLAlchemyRepository(adapter, lines_t, OrderLine))
        self.outbox = SQLAlchemyOutboxStore(adapter, outbox_t)
        self.idem = SQLAlchemyIdempotencyStore(adapter, metadata=metadata)

    async def place_order(self, key: str, customer: str, items: list[tuple[str, int]]) -> Order:
        async def operation() -> Order:
            order = await self.orders.create(Order(customer=customer))
            for sku, qty in items:
                n = await allocate_next_number(self.adapter, lines_t, "line_no",
                                               scope={"order_id": order.id})
                await self.lines.create(OrderLine(order_id=order.id, line_no=n, sku=sku, qty=qty))
            uow.register_event(OrderPlaced(order_id=order.id))
            return order

        async with SQLAlchemyUnitOfWork(self.adapter, outbox_store=self.outbox) as uow:
            order = await self.idem.run(key, {"customer": customer, "items": items},
                                        operation, Order,
                                        scope=f"{get_tenant_id(required=True)}:{customer}")
            await uow.commit()
        return order

async def main():
    configure_logging(json_output=False)
    cfg = ConnectionConfig(name="shop", kind=DatabaseKind.SQLITE,
                           nodes=[NodeConfig(dsn="sqlite+aiosqlite:///shop.db",
                                             role=RoutingRole.MASTER)])
    async with DatabaseFactory([cfg]) as factory:
        adapter = factory.get("shop")
        service = OrderService(adapter)     # מוסיף את טבלת ה-idempotency ל-metadata
        async with adapter.acquire() as s:
            await s.run_sync(lambda ss: metadata.create_all(ss.connection()))

        with tenant_scope("store-1"):
            o1 = await service.place_order("req-1", "dana", [("A1", 2), ("B7", 1)])
            o2 = await service.place_order("req-1", "dana", [("A1", 2), ("B7", 1)])
            print("same order on retry:", o1.id == o2.id)
            try:
                await service.place_order("req-1", "dana", [("Z9", 5)])
            except IdempotencyConflictError:
                print("key reused with a different body -> rejected")
            page = await service.lines.find({"order_id": o1.id}, sort=[SortSpec(field="line_no")])
            print("lines:", [(l.line_no, l.sku) for l in page.items])

        async def publish(record):
            print("publish", record.event_type, record.payload["order_id"])
        await OutboxRelay(service.outbox, publish).run_once()

asyncio.run(main())
```

> שים לב: בתוך `operation` משתמשים ב-`uow` מהבלוק החיצוני (Python מאתר אותו בזמן הריצה). זה עובד כי `operation` נקרא בתוך ה-`async with`.

---

## 24. בדיקות (Tests)

### 24.1 בדיקות לקוד שלך

הדרך הקלה: SQLite בזיכרון, אותו קוד בדיוק.

```python
import pytest
from krossdb import ConnectionConfig, DatabaseFactory, DatabaseKind, NodeConfig

@pytest.fixture
async def adapter():
    cfg = ConnectionConfig(name="t", kind=DatabaseKind.SQLITE,
                           nodes=[NodeConfig(dsn="sqlite+aiosqlite:///:memory:")])
    async with DatabaseFactory([cfg]) as f:
        a = f.get("t")
        async with a.acquire() as s:
            await s.run_sync(lambda ss: metadata.create_all(ss.connection()))
        yield a
```

> ל-`allocate_next_number` ולבדיקות מקביליות עדיף קובץ SQLite זמני (`tmp_path`) או PostgreSQL אמיתי, כי מסד בזיכרון משתף חיבור אחד.

### 24.2 הבדיקות של הספריה עצמה

```bash
pytest -m unit          # מהיר, בלי שירותים חיצוניים
pytest -m integration   # Postgres/MySQL/Mongo/Qdrant אמיתיים ב-Docker (Testcontainers)
ruff check src tests
mypy src
```

בדיקות ה-integration מדולגות אוטומטית אם אין Docker.

---

## 25. תקלות נפוצות ופתרונן

| תסמין | סיבה | פתרון |
|---|---|---|
| `ConfigurationError: ... requires optional dependencies` | לא הותקן הדרייבר | `pip install "krossdb[postgres]"` וכו' |
| PostgreSQL: שגיאת asyncpg בשמירת תאריך | עמודת תאריך בלי אזור זמן (`TIMESTAMP WITHOUT TIME ZONE`) | `DateTime(timezone=True)` |
| `ValidationError_: Unknown column 'x'` | שדה במסנן/עדכון שלא קיים בטבלה | לבדוק שם עמודה |
| שגיאה ב-`create`: עמודה לא קיימת | שדה במודל בלי עמודה תואמת (למשל `tenant_id`, `version`) | להוסיף את כל עמודות `Entity` לטבלה |
| הנתונים "נעלמו" אחרי Unit of Work | לא נקרא `await uow.commit()` | להוסיף commit בסוף הבלוק |
| `NotImplementedError ... transactional event persistence` | `register_event` בלי `outbox_store` | להעביר `outbox_store=` ל-Unit of Work |
| `NoActiveTransactionError` מ-idempotency / numbering | קריאה מחוץ ל-Unit of Work | לעטוף ב-`async with SQLAlchemyUnitOfWork(...)` |
| `database is locked` ב-SQLite עם numbering | קריאה מהמסד לפני `allocate_next_number` | לקרוא לה ראשונה בטרנזקציה |
| `TenantContextMissingError` | שימוש ב-`TenantScopedRepository` בלי `tenant_scope` | לעטוף ב-`with tenant_scope(...)` |
| `QueryTimeoutError` | שאילתה עברה את `statement_timeout_seconds` או חיכתה לנעילה יותר מ-`lock_timeout_seconds` | לבדוק את השאילתה או נעילה מטרנזקציה אחרת (9.5) |
| `schema diff`: "revision(s) ... are not applied" | בתיקייה קובץ שעוד לא רץ על המסד | להריץ `bootstrap`, או למחוק את הקובץ שלא הועלה ולייצר מחדש |
| `schema adopt`: "adopt runs only once" | כבר יש היסטוריה של krossdb במסד | אין צורך להריץ שוב |
| `CircuitBreakerOpenError` | המסד לא זמין, המפסק פתוח | לבדוק את המסד. יחזור לבד אחרי `recovery_timeout_seconds` |
| `schema plan` מחזיר קוד 2 | יש שינוי שדורש מיגרציה מפורשת | לכתוב גרסה עם `sql` |
| שגיאת checksum ב-migrate | נערכה גרסה שכבר הורצה | להחזיר את הקובץ למצבו ולהוסיף גרסה חדשה |
| `migrate` מסרב ב-MySQL | MySQL לא תומך ב-DDL טרנזקציוני | Alembic (`schema init-migrations`) |
| MongoDB: `DSN must include a default database name` | חסר שם מסד בכתובת | `mongodb://host:27017/appdb` |

---

## 26. כרטיס עזר מהיר

```python
# ---- ייבוא ----
from krossdb import (ConnectionConfig, NodeConfig, DatabaseKind, RoutingRole, DatabaseFactory,
                     Entity, SortSpec, DomainEvent, KrossDBError, RecordNotFoundError,
                     tenant_scope, correlation_scope, configure_logging, get_logger)
from krossdb.interfaces.repository import FieldFilter, Operator
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.repositories.document_repository import MongoDBRepository
from krossdb.repositories.vector_repository import QdrantRepository
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore
from krossdb.uow.numbering import allocate_next_number
from krossdb.events.outbox import SQLAlchemyOutboxStore
from krossdb.events.relay import OutboxRelay
from krossdb.multitenancy.context import TenantScopedRepository
from krossdb.schema import build_metadata, load_schema_config
from krossdb.migrations import MigrationRunner, bootstrap, diff_sql, load_migrations, plan_schema
from krossdb.core.exceptions import DuplicateRecordError, IdempotencyConflictError

# ---- Repository ----
await repo.create(entity)
await repo.get_by_id(id) / get_by_id_or_raise(id)
await repo.update(id, {"f": v}, extra_criteria=[...])
await repo.delete(id)
await repo.find(criteria, limit=50, offset=0, sort=[SortSpec(field="f", descending=True)])
await repo.count(criteria) / exists(criteria)
await repo.bulk_create([...]) / bulk_update({id: {...}}) / bulk_delete([ids])

# ---- טרנזקציה ----
async with SQLAlchemyUnitOfWork(adapter, outbox_store=store) as uow:
    ...
    uow.register_event(Evt(...))
    await uow.commit()
```

```bash
krossdb init
krossdb health
krossdb schema create  --connection primary --schema schema.yaml
krossdb schema plan    --connection primary --schema schema.yaml
krossdb schema migrate --connection primary --manifest migrations/ --dry-run
krossdb schema migrate --connection primary --manifest migrations/
krossdb schema bootstrap --connection primary --schema schema.yaml --manifest migrations/ --create-database
krossdb schema diff     --connection primary --schema schema.yaml --migrations migrations/
```

---

## 27. שימוש מינימלי: מ-Amandex ל-krossdb

רוב היכולות במדריך הזה הן אופציונליות. אם האפליקציה צריכה רק PostgreSQL, כמו Amandex, מספיק להכיר **ארבעה דברים**: `DatabaseFactory`, ‏`SQLAlchemyRepository`, ‏`SQLAlchemyUnitOfWork`, והמיגרציות. הפרק הזה מראה איך כל פעולה מוכרת משכבת המסד של Amandex נכתבת ב-krossdb.

### 27.1 מה מוותרים עליו בגרסה המינימלית

| יכולת | צריך בגרסה המינימלית? |
|---|---|
| `Entity` (שדות `tenant_id`, `version` וכו') | **לא.** כל מודל Pydantic רגיל עובד, כל עוד שמות השדות תואמים לעמודות |
| Replicas, Pool, Retry, Circuit Breaker | לא. ברירות המחדל עובדות לבד |
| Outbox, Tenants, Cache, Mongo, Qdrant | לא |
| הגדרת טבלאות בקוד | **לא.** אפשר לטעון את `db_config.json` הקיים של Amandex כמו שהוא |

### 27.2 הכנה (פעם אחת באפליקציה)

```python
from krossdb import ConnectionConfig, DatabaseFactory, DatabaseKind, NodeConfig
from krossdb.schema import build_metadata, load_schema_config

# אותו קובץ db_config.json של Amandex, בלי שינוי
metadata = build_metadata(load_schema_config("db_config.json"))

config = ConnectionConfig(
    name="main",
    kind=DatabaseKind.POSTGRESQL,
    nodes=[NodeConfig(dsn="postgresql+asyncpg://user:pass@localhost:5432/amandex")],
)
factory = DatabaseFactory([config])
await factory.connect_all()          # בעליית השרת
db = factory.get("main")
```

### 27.3 מודל ו-Repository לכל טבלה

```python
import uuid
from datetime import datetime
from pydantic import BaseModel
from krossdb.repositories.relational_repository import SQLAlchemyRepository

class Supplier(BaseModel):           # BaseModel רגיל, לא חייבים Entity
    id: uuid.UUID
    name: str
    created_at: datetime | None = None

suppliers = SQLAlchemyRepository(db, metadata.tables["suppliers"], Supplier)
```

ב-Amandex עוברים שם טבלה כמחרוזת (`"suppliers"`) ומקבלים `dict`. ב-krossdb מגדירים פעם אחת מודל, ואחר כך מקבלים אובייקט עם שדות מוקלדים ובדיקת ערכים.

### 27.4 טבלת המרה

| Amandex | krossdb |
|---|---|
| `insert(conn, "suppliers", {...})` | `await suppliers.create(Supplier(...))` |
| `get_all(conn, "suppliers", filter={"id": sid}, count=1)` | `await suppliers.get_by_id(sid)` |
| `get_all(conn, t, filter=f, offset=o, count=c)` | `(await repo.find(f, offset=o, limit=c)).items` |
| `get_all(..., order_by="name")` | `repo.find(..., sort=[SortSpec(field="name")])` |
| `count_all(conn, t, filter=f)` | `await repo.count(f)` |
| `update(conn, t, {"name": "x"}, {"id": sid})` | `await repo.update(sid, {"name": "x"})` |
| `update(...)` עם filter שאינו לפי id | SQL ישיר (27.6) |
| `delete(conn, t, {"id": sid})` | `await repo.delete(sid)` |
| `insert_transaction(conn, [(t1, d1), (t2, d2)])` | Unit of Work (27.5) |
| `insert_with_next_number(...)` | `allocate_next_number(...)` בתוך Unit of Work (פרק 12) |
| `sql_migrations.py` + `migrations/NNNN_*.sql` | `krossdb schema migrate --manifest migrations/` (פרק 16) |
| `db_config.json` | `krossdb schema create --schema db_config.json` (פרק 15.5) |

הבדלים שחשוב להכיר:

- `update` ו-`delete` ב-Amandex מחזירים כמה שורות השתנו. ב-krossdb, `update` מחזיר את השורה המעודכנת (או זורק `RecordNotFoundError`), ו-`delete` מחזיר `True`/`False`.
- ב-Amandex כל פונקציה פותחת וסוגרת חיבור. ב-krossdb יש Pool, ומחוץ ל-Unit of Work כל קריאה נשמרת מיד, בדיוק כמו ב-Amandex.
- krossdb היא async: כל קריאה צריכה `await`, והקוד שקורא לה צריך להיות `async def`.

### 27.5 כמה הכנסות בטרנזקציה אחת

```python
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

# Amandex: insert_transaction(conn, [("orders", order), ("order_lines", line)])
async with SQLAlchemyUnitOfWork(db) as uow:
    await orders.create(order)
    await lines.create(line)
    await uow.commit()
```

### 27.6 חיפוש חופשי בכמה עמודות (search)

ב-`get_all` של Amandex יש `search` + `search_columns`, שמחפש טקסט ב**אחת** מכמה עמודות (OR), בלי תלות באותיות גדולות/קטנות (`ILIKE`). ל-`find` של krossdb אין OR, ו-`Operator.CONTAINS` משתמש ב-`LIKE` (ב-PostgreSQL הוא **רגיש** לאותיות גדולות/קטנות). לחיפוש בעמודה אחת זה מספיק:

```python
page = await suppliers.find([FieldFilter(field="name", operator=Operator.CONTAINS, value=term)])
```

לחיפוש כמו של Amandex כותבים SQL ישיר עם פרמטרים:

```python
from sqlalchemy import text

async with db.acquire() as session:
    rows = (await session.execute(
        text("SELECT * FROM suppliers "
             "WHERE name ILIKE :q OR CAST(id AS TEXT) ILIKE :q "
             "ORDER BY name LIMIT :n OFFSET :o"),
        {"q": f"%{term}%", "n": 50, "o": 0},
    )).mappings().all()
```

> אם מעבירים חיפוש שהמשתמש הקליד, יש להחליף בו `%` ו-`_` בגרסה עם `\`, כדי שיחופשו כתווים רגילים.

### 27.7 סיכום

בגרסה המינימלית, הקוד שכותבים ב-krossdb קצר בערך כמו ב-Amandex. ההבדל העיקרי הוא מודל Pydantic אחד לכל טבלה. בתמורה מקבלים שגיאות אחידות, Pool חיבורים, טרנזקציות בלי לנהל cursor ידנית, ומיגרציות עם בדיקת checksum. כל שאר היכולות במדריך זמינות כשיהיה בהן צורך, ואפשר להתעלם מהן עד אז.

---

*קישורים נוספים במאגר: `README.md`, `docs/schema-migrations.md`, `examples/quickstart.py`, `examples/schema.yaml`, `examples/migrations.yaml`, `examples/section-list-schema.json`, `examples/sql-migrations/`.*
