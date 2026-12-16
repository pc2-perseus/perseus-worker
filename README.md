# PERSEUS Worker

PERSEUS workers can be used to outsource specific tasks outside PERSEUS core.

Examples:
* Initializing a new compute project on your cluster, where you need to trigger scripts on a specific machine
* Very time-consuming tasks, which should not block a process within PERSEUS core

## Functionality

A PERSEUS core instance can submit jobs to a PERSEUS worker.
Please note that the logic required for a job has to be added to the worker and is not sent between the components.
Basically, PERSEUS core announces that a job has to be done (data can be added).
The worker will execute the job and tell PERSEUS core that the job has finished by using a callback given when the job was submitted in the first place.

```mermaid

sequenceDiagram
    PERSEUS core->>PERSEUS worker: Submit worker job
    PERSEUS worker-->>PERSEUS core: Announce successful submission
    activate PERSEUS worker
    PERSEUS worker->>PERSEUS worker: Execute job
    PERSEUS worker->>PERSEUS core: Callback
    deactivate PERSEUS worker
    activate PERSEUS core
    PERSEUS core->>PERSEUS core: Handle callback
    PERSEUS core-->>PERSEUS worker: Announce successful callback
    deactivate PERSEUS core
    

```

## Run worker

To run the PERSEUS worker follow these steps:
1. Install python (tested on python 3.12)
2. Install [uv](https://docs.astral.sh/uv/) and sync dependencies:
```shell
uv sync
```
3. [Add PERSEUS instance to whitelist](#add-perseus-instance-to-whitelist)
4. [Add the worker's logic](#add-worker-logic)
5. Run from the main directory:
```shell
uv run fastapi run main.py
```

For more information on running the webserver take a look at [the fastapi documentation](https://fastapi.tiangolo.com/deployment/manually/).

## Add PERSEUS instance to whitelist

To allow a certain PERSEUS instance to submit jobs to the worker, you must add it to the whitelist.
To do so, create a file `whitelist.txt` and add the URL of the PERSEUS core instance (one per line).
Please be reminded to add the complete URL to the core instance, i.e. `https://core.perseus.my-institution.com/api`.
Empty lines and lines starting with `#` are ignored. Trailing slashes are removed.

```
# production
https://core.perseus.my-institution.com/api
```

The whitelist is read **once at startup**; restart the worker after changing it. The log shows the whitelisted instances
at startup, and an error if `whitelist.txt` is missing or empty (all jobs would be rejected).

### Token verification

Every job carries a token signed by the PERSEUS core instance that submitted it. The worker fetches the public key
from `<core URL>/public-key` and verifies the token locally. The keys are fetched in the background at startup and
cached, so usually no request to core is necessary when a job is submitted:

- A cached key is used for `PUBLIC_KEY_CACHE_TTL` seconds.
- If a token does not match a cached key (e.g. core created a new key pair), the key is fetched again, but at most once
  per `PUBLIC_KEY_REFRESH_INTERVAL` seconds per instance.
- If a key cannot be fetched, the instance is skipped for `PUBLIC_KEY_RETRY_INTERVAL` seconds.
- Keys of several instances are fetched in parallel, so an unreachable instance does not delay jobs of other instances.

Rejected tokens (expired, not yet valid, malformed, issued for another job, not signed by a whitelisted instance) are
answered with `403` and logged as one warning line. Core and worker hosts should be time-synchronized (NTP); a clock
difference of up to `TOKEN_LEEWAY` seconds is tolerated.

The following environment variables can be used to adjust the token verification:

| Variable | Default | Meaning |
|---|---|---|
| `PUBLIC_KEY_CACHE_TTL` | `3600` | Seconds a fetched public key is used before it is fetched again |
| `PUBLIC_KEY_REFRESH_INTERVAL` | `60` | Minimum seconds between two fetches of the same key after a token did not match |
| `PUBLIC_KEY_RETRY_INTERVAL` | `60` | Seconds an instance is skipped after its key could not be fetched |
| `PUBLIC_KEY_FETCH_TIMEOUT` | `10` | Timeout in seconds for fetching a public key |
| `TOKEN_LEEWAY` | `30` | Tolerated clock difference in seconds between core and worker |

Invalid values are reported at startup and replaced by the default.

## Add worker logic

To allow the worker to actually work on jobs, you can add so-called handlers. You can add as many handlers as you like.
Each handler should accept only one type of jobs.

To add a handler, you can either use an already existing handler from the
[publicly available plugins](https://github.com/pc2-perseus/perseus-plugins) or create a new one.

### Add already existing handler

Let's say you have a new worker and downloaded a handler called `ExecuteSlurmMagic.py`.
You only need to move the file to the `handlers` directory. Your file structure should look like this:

```

|-- handlers
|   |-- __init__.py
|   |-- BaseHandler.py
|   |-- EchoHandler.py
|   |-- ExecuteSlurmMagic.py

```

In case the handler is not only a file but a package, it works the same way:

```

|-- handlers
|   |-- __init__.py
|   |-- BaseHandler.py
|   |-- EchoHandler.py
|   |-- slurm_handler_package

```

Done! Your handler is now ready to use.


### Create a new handler

Let's say we want to implement a handler called `MyAwesomeHandler`.
First, we would need to create the file `handlers/MyAwesomeHandler.py`.

Then, we need to create a new class called `MyAwesomeHandler` which inherits from `BaseHandler`,
add an attribute `path` and implement the asynchronous classmethod `handle_request`:

```python
from typing import Any
from .BaseHandler import BaseHandler


class MyAwesomeHandler(BaseHandler):
    path: str = "my-path"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False) -> dict[str, Any]:
        ...
```

The `path` attribute defines to which path the handler should listen to when a new job will be submitted.
A handler can only listen to one path.
The path has to be unique across all handlers of a worker. Leading and trailing slashes are ignored, so `echo` and
`/echo` are the same path. Classes without a `path` (e.g. base classes for other handlers) are ignored.

Add your handler's logic to the `handle_request` method.
The parameter `payload` is the payload given by PERSEUS core when submitting a job.
This can be used to transfer data that is necessary to execute the job.
To handle tasks differently when the worker runs in development mode, you can make use of the `dev_mode` parameter.

`handle_request` has to return a `dict` that can be serialized to JSON. Convert objects of client libraries before
returning them (e.g. `zeep.helpers.serialize_object(result, dict)`) and dates to strings.

### Handler discovery at startup

All handlers are discovered once when the worker starts. The log shows the registered paths, e.g.
`Registered handlers: /echo (EchoHandler), /my-path (MyAwesomeHandler)`.

A handler is **not** registered if

- its module cannot be imported (e.g. syntax error, missing import or missing dependency),
- its `path` is empty or not a string,
- its `handle_request` is not implemented or not `async`,
- another handler declares the same `path` (then none of these handlers is registered).

The other handlers keep working. Each problem is logged as an error at startup (including the traceback for import
errors), followed by the summary line `HANDLER SETUP INCOMPLETE: <n> problem(s) ...`. Check the log for this line after
deploying new handlers.

A job for a path without a registered handler is rejected with `404 Not Found`, so `submit_worker_job` in PERSEUS
core returns `None` immediately. The path is only checked after the token, so unauthenticated requests receive `403`.

### Results and errors

Every job ends with exactly one callback to the `callback_url`. If the handler finishes successfully, its result is
sent (with the additional key `job_id`). Otherwise, the callback contains a single key `error` with a message:

| Situation | Content of `error` |
|---|---|
| The handler raises an exception | `Handler for path '<path>' raised <ExceptionType>: <message>` |
| The handler returns something other than a `dict` | `Handler for path '<path>' returned <type> instead of a dict` |
| The result is not JSON serializable | `Result of handler for path '<path>' is not JSON serializable: <details>` |
| The job exceeds its `timeout` | `Job exceeded the timeout of <timeout> s and was terminated` |
| The handler process dies without a result | `Handler process ended without result (exit code <code>)` |

The exception message is sent to PERSEUS core, so make sure it does not contain secrets (passwords, session IDs, ...).
The full traceback is written to the worker's log.

The `timeout` given when submitting a job is enforced: a handler that runs longer is terminated (`SIGTERM`, followed
by `SIGKILL` after 5 seconds). The timeout has to be a positive number.

On `SIGTERM`, a `SystemExit` exception is raised in the handler, so `finally` blocks and context managers still run
(e.g. to close sessions of remote APIs or to release locks). This cleanup has to finish within the 5 seconds.
Do not catch `BaseException` or `SystemExit` in handlers, otherwise the handler is only stopped by `SIGKILL`.

## Bigger handler codebases

In case you have multiple files which the handler imports, you maybe want to structure your code in a directory.
To do so, create a new directory and handle it as a python package, meaning you need to add a `__init__.py` at top-level
and import your handler there. An example could look like this:

```

|-- handlers
|   |-- __init__.py
|   |-- BaseHandler.py
|   |-- EchoHandler.py
|   |-- my_handler
|   |   |-- __init__.py
|   |   |-- MyAwesomeHandler.py
|   |   |-- helper1.py
|   |   |-- helper2.py

```

The `__init__.py` would look like this:

```python
from .MyAwesomeHandler import MyAwesomeHandler
# you can add more imports, this is the required minimum 
```

## Submit job to worker

In your custom state or service within PERSEUS core, import the following:

```python
from perseus.utils.submit_worker_job import submit_worker_job
```

Then, call it like this:

```python
job_id = submit_worker_job(
    worker_url="https://my.perseus.worker/path",  # where to access the worker, including the path so the worker knows which handler to use
    payload={"my": "data"},  # any data you want to submit with the job, has to be dict
    callback_url="https://core.perseus.my-institution.com/api/service/MyService/callback",  # what URL the worker should request as callback, usually a service
    worker_timeout=600,  # seconds until the job will be terminated (default is 3600)
    request_timeout=10,  # seconds until the request towards the worker will time out (default is 5)
)  # returns either the assigned job_id (str) or None in case there was an error

```

## Run tests

```shell
uv run pytest
```

## Run worker in development mode

To run the worker in development mode to test its functionality, start it as follows:

```shell
DEV_MODE=1 uv run fastapi run main.py
```

This deactivates all security mechanisms and allows you to send jobs yourself using HTTP requests.

To run a test, your HTTP request should look like this:

- HTTP method: `POST`
- URL: `http://localhost:8000/<PATH>` (change the port if you started fastapi with a different port)
- Body: JSON string with following keys:
  - payload: A JSON object, used as payload for the job
  - timeout: A number, indicating how long the worker should run the job before it will be terminated (in seconds)

An example to test the echo handler with curl could look like this:

```bash

curl --location 'localhost:8000/echo' \
--header 'Content-Type: application/json' \
--data '{"payload": {"my": "data"}, "timeout": 10}'

```
