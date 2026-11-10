import asyncio
import logging
import traceback
from collections import deque
from typing import Deque, Dict, List, Optional, Set

from bson import ObjectId

from .config import PipelineConfig, PipelineState
from .configuration import Configuration
from .db import get_pipeline_db_client
from .dto import PipelineCreation
from .dto.dto import UserDto
from .pipeline import Pipeline, Step
from .pipeline.lock import pipelineMutex
from .schedules.pipeline_scheduler import PipelineScheduler

logger = logging.getLogger(__name__)


class PipelineServer:
    # How many pipelines stay reachable through `pipelines` after they were added. Their step
    # results are released as soon as they end, so what is kept here is only bookkeeping.
    RECENT_PIPELINES = 50

    def __init__(self, pipeline_configs: List[PipelineConfig], config_definitions: List[Configuration]):
        self.event_loop: Optional[asyncio.AbstractEventLoop] = None
        self.pipelines: Deque[Pipeline] = deque(maxlen=self.RECENT_PIPELINES)
        self.running_tasks: Set[asyncio.Task] = set()
        self._pipeline_tasks: Dict[ObjectId, Set[asyncio.Task]] = {}
        self.pipeline_db_client = get_pipeline_db_client()
        self.pipeline_configs = pipeline_configs
        self.config_definitions = config_definitions
        self.scheduler = PipelineScheduler(self)

    async def bind_event_loop(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        self.event_loop = loop or asyncio.get_running_loop()
        await self.scheduler.initialize()

    async def add_pipeline(
        self,
        pipeline_config: PipelineConfig,
        pipeline_creation: PipelineCreation,
        user: UserDto,
        schedule_id: Optional[str] = None,
    ) -> Pipeline:
        pipeline = Pipeline(pipeline_config, pipeline_creation, self.pipeline_db_client, user, schedule_id=schedule_id)
        await pipeline.initialize()
        self.pipelines.append(pipeline)
        logger.info(f"Added pipeline '{pipeline.name}'")
        async with pipelineMutex:
            for _, pipeline_step in pipeline.steps.items():
                if all(dependency.state == PipelineState.FINISHED for dependency in pipeline_step.dependencies):
                    logger.debug(
                        f"Added pipeline step, '{pipeline_step.name()}' ({pipeline_step.id}) from pipeline '{pipeline.name}' ({pipeline.id})"
                    )
                    self._start_step(pipeline_step)
        return pipeline

    def _start_step(self, step: Step) -> asyncio.Task:
        pipeline = step.pipeline
        task = self.event_loop.create_task(self._execute_step(step))
        self.running_tasks.add(task)
        self._pipeline_tasks.setdefault(pipeline.id, set()).add(task)
        task.add_done_callback(lambda done: self._step_task_done(pipeline, done))
        return task

    def _step_task_done(self, pipeline: Pipeline, task: asyncio.Task) -> None:
        self.running_tasks.discard(task)
        tasks = self._pipeline_tasks.get(pipeline.id)
        if tasks is None:
            return
        tasks.discard(task)
        if tasks:
            return
        del self._pipeline_tasks[pipeline.id]
        pipeline.results.clear()
        logger.debug(f"Released step results of pipeline '{pipeline.name}' ({pipeline.id})")

    async def _execute_step(self, step: Step):
        logger.info(f"Executing step '{step.name()}'")
        pipeline = step.pipeline

        async with pipelineMutex:
            await step.set_state(PipelineState.RUNNING)
        logger.debug(f"Execute step, '{step.name()}' ({step.id}) from pipeline ''{pipeline.name}' ({pipeline.id})")

        try:
            await step.run()
            logger.debug(
                f"Finished executing step, '{step.name()}' ({step.id}) from pipeline '{pipeline.name}' ({pipeline.id})"
            )
        except Exception as e:
            async with pipelineMutex:
                logger.debug(traceback.format_exc())
                logger.warning(
                    f"Step '{step.name()}' ({step.id}) from pipeline '{pipeline.name}' ({pipeline.id}) ran into an error ({e})"
                )
                await step.set_state(PipelineState.ERROR)
                return

        async with pipelineMutex:
            await step.set_state(PipelineState.FINISHED)
            if pipeline.state == PipelineState.FINISHED:
                logger.info(f"Pipeline '{pipeline.name}' ({pipeline.id}) finished with state {pipeline.state}")
                return

            for dependent in step.dependent_steps:
                if dependent.state != PipelineState.OPEN:
                    continue
                if all(dependency.state == PipelineState.FINISHED for dependency in dependent.dependencies):
                    logger.debug(
                        f"Added pipeline step, '{dependent.name()}' ({dependent.id}) from pipeline '{pipeline.name}' ({pipeline.id})"
                    )
                    self._start_step(dependent)
