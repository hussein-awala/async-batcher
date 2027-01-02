# Use a batcher from synchronous code

Flask, Django views and other WSGI applications handle each request in a thread. A batcher belongs to
one asyncio event loop, so the threads need one loop to share. The
[`BatcherThread` recipe](../examples/recipes/sync_bridge.py) runs a batcher on its own thread and lets
any other thread call it. Copy the class into your application. It uses only the standard library and
the core package.

Your bulk function can be synchronous or asynchronous in either case. This page is about the callers.
In an asynchronous application, such as [FastAPI](fastapi-recipe.md), you don't need it.

## Try it

From a [recipe checkout](installation.md#run-the-repository-recipes):

```bash
uv run --no-sync python -m examples.recipes.sync_bridge
```

Sixteen threads make 64 blocking calls. The batch sizes vary between runs, but there are far fewer
than 64 batches.

## Add it to an application

Create one `BatcherThread` per process and keep it open while the process serves requests:

```python
from async_batcher import AsyncBatcher, QueueFullException

from my_app.sync_bridge import BatcherThread  # Your copy of the recipe.


def predict_many(rows: list[list[float]]) -> list[float]:
    return model.predict(rows).tolist()


def open_batcher():
    return AsyncBatcher.from_callable(
        predict_many, max_batch_size=32, max_queue_size=128, max_queue_time=0, discard_cancelled=True
    )


predictions = BatcherThread(open_batcher)


def view(row):
    try:
        return {"score": predictions.call(row, timeout=2)}, 200
    except QueueFullException:
        return {"error": "busy"}, 503
    except TimeoutError:
        return {"error": "timed out"}, 504
```

Enter the context when a worker starts and leave it when the worker stops. With Gunicorn:

```python
# gunicorn.conf.py
def post_fork(server, worker):
    from my_app.views import predictions

    predictions.__enter__()


def worker_exit(server, worker):
    from my_app.views import predictions

    predictions.__exit__(None, None, None)
```

**Start it after the fork.** A thread does not survive `fork()`, so a bridge started in a preloaded
parent process leaves its workers without an event loop.

If the bulk function needs an async client, open it inside the loop that uses it:

```python
from contextlib import asynccontextmanager


@asynccontextmanager
async def open_batcher():
    async with make_async_client() as client:
        async with AsyncBatcher.from_callable(client.embed_many, max_batch_size=32) as batcher:
            yield batcher
```

## What to expect

- **Threads limit the batch size.** Each blocked thread holds one item, so a worker with 8 threads
  never builds a batch of more than 8. Processes have separate batchers. Prefer more threads
  to more processes when larger batches matter.
- **A timeout stops the wait, not the work.** An item still in the queue is dropped with
  `discard_cancelled=True`. A batch already sent completes, and its writes stay.
- **Leaving the context finishes accepted calls** and refuses new ones with `RuntimeError`. It waits as
  long as the work does, so give the bulk call its own timeout.
- **Errors reach the calling thread**, including a full queue and a failure for a single item.
- Calling from the batcher's own thread raises an error instead of blocking forever.

If one thread already holds the whole list, call the bulk function directly. See
[Should you batch?](when-to-batch.md)
