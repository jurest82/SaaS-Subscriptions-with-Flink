import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import (FileResponse, RedirectResponse,
                               StreamingResponse)
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from backend.auth import (SESSION_SECONDS, check_credentials, new_secret, sign,
                          verify)
from backend.clients import (ApiError, Database, FlinkClient, GeneratorClient,
                             KafkaOps, VerifierClient)
from backend.live import Live, MetricsReader, Poller
from backend.reset import Reset
from backend.snapshots import verification_view
from backend.validation import validate_price

LOGGER = logging.getLogger('backend')
STATIC = Path(__file__).resolve().parent / 'static'

USER = os.environ.get('APP_USER', 'demo')
PASSWORD = os.environ.get('APP_PASSWORD', 'demo')
SECRET = os.environ.get('APP_SECRET') or new_secret()
COOKIE_SECURE = os.environ.get('COOKIE_SECURE', '0') == '1'
KAFKA = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
REGISTRY = os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
DATABASE_URL = os.environ.get('DATABASE_URL',
                              'postgresql://saas:saas@postgres:5432/saas')
FLINK_REST = os.environ.get('FLINK_REST_URL', 'http://flink-jobmanager:8081')
GENERATOR_URL = os.environ.get('GENERATOR_URL', 'http://generator:8090')
VERIFIER_URL = os.environ.get('VERIFIER_URL', 'http://verifier:8091')
CHECKPOINTS = os.environ.get('CHECKPOINTS_DIR', '/opt/flink/checkpoints')

generator = GeneratorClient(GENERATOR_URL)
verifier = VerifierClient(VERIFIER_URL)
flink = FlinkClient(FLINK_REST)
database = Database(DATABASE_URL)
kafka = KafkaOps(KAFKA)
resetter = Reset(generator, flink, kafka, database, verifier, CHECKPOINTS,
                 lambda: live.ready())
live = Live(resetter.snapshot)
reader = MetricsReader(KAFKA, REGISTRY, live)
poller = Poller(live, flink, kafka, generator)


def topics_cleared():
    live.clear()
    reader.restart()


kafka.on_cleared = topics_cleared


@asynccontextmanager
async def lifespan(_app):
    if (USER, PASSWORD) == ('demo', 'demo'):
        LOGGER.warning('The credentials are the demo ones: set APP_USER and '
                       'APP_PASSWORD')
    reader.start()
    poller.start()
    yield
    reader.stop()
    poller.stop()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)
app.mount('/static', StaticFiles(directory=STATIC), name='static')


class Login(BaseModel):
    user: str
    password: str


class Rate(BaseModel):
    rate: int


class Price(BaseModel):
    plan_id: str
    country: str
    price: float


def session(request: Request):
    user = verify(request.cookies.get('session', ''), SECRET)
    if user is None:
        raise HTTPException(status_code=401, detail='login required')
    return user


def forward(action):
    try:
        return action()
    except ApiError as error:
        raise HTTPException(status_code=error.status,
                            detail=error.body.get(
                                'error', 'the request failed')) from error
    except OSError as error:
        raise HTTPException(
            status_code=502,
            detail=f'the service does not answer: {error}') from error


@app.get('/login')
def login_page():
    return FileResponse(STATIC / 'login.html')


@app.post('/api/login')
def login(body: Login, response: Response):
    if not check_credentials(body.user, body.password, USER, PASSWORD):
        time.sleep(1)
        raise HTTPException(status_code=401, detail='wrong user or password')
    response.set_cookie('session',
                        sign(body.user, SECRET),
                        max_age=SESSION_SECONDS,
                        httponly=True,
                        samesite='lax',
                        secure=COOKIE_SECURE)
    return {
        'user': body.user
    }


@app.post('/api/logout')
def logout(response: Response):
    response.delete_cookie('session')
    return {}


@app.get('/')
def index(request: Request):
    if verify(request.cookies.get('session', ''), SECRET) is None:
        return RedirectResponse('/login')
    return FileResponse(STATIC / 'index.html')


@app.get('/api/state', dependencies=[Depends(session)])
def state():
    return live.state()


@app.get('/api/history', dependencies=[Depends(session)])
def history():
    with live.lock:
        return list(live.history)


@app.get('/api/verification', dependencies=[Depends(session)])
def verification():
    with live.lock:
        latest = live.latest
        generator_state = (live.generator or {}).get('state')
        lag_events = live.flink.get('lag_events')
    summary = forward(
        lambda: verifier.summary(exact=generator_state == 'paused'))
    view = verification_view(latest['rows'] if latest else None, summary,
                             generator_state, lag_events)
    if view is None:
        raise HTTPException(status_code=503, detail='there are no metrics yet')
    return view


@app.get('/api/stream', dependencies=[Depends(session)])
async def stream(request: Request):

    async def events():
        while not await request.is_disconnected():
            yield f'event: state\ndata: {json.dumps(live.state())}\n\n'
            await asyncio.sleep(1)

    return StreamingResponse(events(),
                             media_type='text/event-stream',
                             headers={
                                 'Cache-Control': 'no-cache',
                                 'X-Accel-Buffering': 'no'
                             })


@app.post('/api/start', dependencies=[Depends(session)])
def start():
    return forward(lambda: generator.post('/start'))


@app.post('/api/pause', dependencies=[Depends(session)])
def pause():
    return forward(lambda: generator.post('/pause'))


@app.post('/api/extend', dependencies=[Depends(session)])
def extend():
    return forward(lambda: generator.post('/extend'))


@app.post('/api/rate', dependencies=[Depends(session)])
def rate(body: Rate):
    return forward(lambda: generator.post('/rate', {
        'rate': body.rate
    }))


@app.post('/api/scenario/{name}', dependencies=[Depends(session)])
def scenario(name: str):
    return forward(lambda: generator.post('/scenario', {
        'name': name
    }))


@app.get('/api/prices', dependencies=[Depends(session)])
def prices():
    return database.prices()


@app.post('/api/price', dependencies=[Depends(session)])
def price(body: Price):
    try:
        value = validate_price(body.plan_id, body.country, body.price)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    row = database.update_price(body.plan_id, body.country, value)
    if row is None:
        raise HTTPException(status_code=404, detail='that plan does not exist')
    return row


@app.post('/api/flink/crash', dependencies=[Depends(session)])
def crash():
    cancelled = forward(flink.cancel_all)
    if not cancelled:
        raise HTTPException(status_code=409, detail='there is no job to stop')
    return {
        'cancelled': cancelled
    }


@app.post('/api/reset', status_code=202, dependencies=[Depends(session)])
def reset():
    if not resetter.start():
        raise HTTPException(status_code=409,
                            detail='a reset is already running')
    return resetter.snapshot()
