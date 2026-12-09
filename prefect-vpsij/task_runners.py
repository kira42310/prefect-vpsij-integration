from __future__ import annotations

from contextlib import ExitStack
from typing import (
    # TYPE_CHECKING,
    Any,
    # Callable,
    Coroutine,
    Iterable,
    Optional,
    Set,
    TypeVar,
    Union,
    overload,
    Literal
)

from typing_extensions import ParamSpec

from prefect.client.schemas.objects import State, RunInput
from prefect.futures import PrefectFuture, PrefectWrappedFuture
from prefect.logging.loggers import get_logger, get_run_logger
from prefect.task_runners import TaskRunner
from prefect.tasks import Task
from datetime import timedelta
from pathlib import Path

from vPSIJ_wrapper import vPSIJ_wrapper
import vPSIJ
import pickle

logger = get_logger(__name__)

P = ParamSpec("P")
T = TypeVar("T")
F = TypeVar("F", bound=PrefectFuture[Any])
R = TypeVar("R")

class PrefectvPSIJFuture(PrefectWrappedFuture[R, vPSIJ.Executor]):

  # This function will wait the PSI/J query the job scheduler and get the complete status 
  # Parameters
  # - timeout, float, Optional, set the timeout time
  # Return: no return 
  def wait(self, timeout: Optional[float] = None ) -> None:
    try:
      result = self.wrapped_future.wait( )
    except Exception:
      return 'Something go wrong => todo****'
    # if isinstance(result, State):
    #     self._final_state = result
    self._final_state = result
  
  # This function will return the results from the job by callling _get_results function, if the _final_state has value. If the _final_state does not has value, the wait function will be invoke and wait until the PSI/J get the complete status from the job scheduler and wall _get_restuls function
  # parameters:
  # - timeout, float, Optional, set the timeout time
  # - raise_on_failure, bool, default = True, Not use in this implemenatation
  # Return: Results and error messages from the job
  def result( self, timeout: Optional[float] = None, raise_on_failure: bool = True ) -> R:
    if not self._final_state:
      try:
        result_state = self.wrapped_future.wait( )
      # except distributed.TimeoutError as exc:
      #     raise TimeoutError( f"Task run {self.task_run_id} did not complete within {timeout} seconds" ) from exc
      except Exception: # PSI/J dese not have timeout exceptiond
        return "Timeout Error"
      
      # if isinstance( future_result, State ):
      #     self._final_state = future_result
      # else:
      #     return future_result
    #return self._get_results( self.wrapped_future.spec.attributes.custom_attributes['tmp_output'] )
    output = self._get_results( self.wrapped_future.job.spec.custom_key_value['tmp_output'] )
    if output[1] is not None:
        raise output[1]
    return output[0]


  # This function will receive the output file location, use pickle to deserialize the files, and return the results and error messages in dict(key, value) data type. Keys "results" for results from the job, "errors" for error messages
  # parameters:
  # output_file_location, [str, Path], the output file location 
  # Return: dict[results, error messages]
  def _get_results( self, output_file_location: Union[str, Path] ):
    with open( output_file_location, 'rb' ) as f:
      output = pickle.load( f )
    #return { 'results': output[0], 'errors': output[1] }
    # output[0] is results, output[1] is exception
    return output 

class vPSIJTaskRunner( TaskRunner ):

  def __init__( self, instance: str, job_spec: Dict[ str, object], work_directory: Union[ str, Path, None ] = None, keep_files = False ):
    self.instance = instance
    self.job_spec = job_spec
    self.job_executor = vPSIJ_wrapper( instance, spec = job_spec, work_directory = work_directory )

    self._exit_stack = ExitStack()

    super().__init__()

  def __eq__( self, other: object ) -> bool:
    if isinstance( other, vPSIJTaskRunner ):
      return (
        self.instance == other.instance and
        self.job_spec == other.job_spec
      )
    else:
      return False

  def duplicate( self ):
    return type( self )(
      instance = self.instance,
      job_spec = self.job_spec,
      work_directory = self.job_executor.job.work_directory
    )

  @overload
  def submit(
    self,
    task: "Task[Any, R]",
    parameters: dict[ str, Any ],
    wait_for: Iterable[ PrefectvPSIJFuture[ R ] ] | None = None,
    dependencies: dict[ str, Set[ RunInput] ] | None = None
  ) -> PrefectvPSIJFuture[ R ]: ...

  def submit(
    self,
    task: "Task[Any, R]",
    parameters: dict[ str, Any ],
    wait_for: Iterable[ PrefectvPSIJFuture[ R ] ] | None = None,
    dependencies: dict[ str, Set[ RunInput] ] | None = None,
    secure_channel: bool = False,
    callback_address: Literal[ 'hostname', 'ip', 'custom' ] = 'hostname',
    custom_callback_address: Optional[ str ] = None,
    custom_callback_port: Optional[ str ] = None,
    updater_ssh_user_address: Optional[ str ] = None
  ) -> PrefectvPSIJFuture[ R ]:

    if parameters == None:
      submiited_job = self.job_executor.submit_python.submit_python( 
        task.fn, 
        secure_channel = secure_channel, 
        callback_address = callback_address,
        custom_callback_address = custom_callback_address,
        custom_callback_port = custom_callback_port,
        updater_ssh_user_address = updater_ssh_user_address
      ) 
    else:
      submiited_job = self.job_executor.submit_python.submit_python( 
        task.fn, 
        kwargs = parameters, 
        secure_channel = secure_channel, 
        callback_address = callback_address,
        custom_callback_address = custom_callback_address,
        custom_callback_port = custom_callback_port,
        updater_ssh_user_address = updater_ssh_user_address
      ) 
    if not isinstance( self.job_executor.job.spec.custom_key_value, dict ):
      self.job_executor.job.spec.custom_key_value = {}
    self.job_executor.job.spec.custom_key_value['tmp_output'] = submiited_job[ 'result_path' ]
    return PrefectvPSIJFuture[ R ]( task_run_id = self.job_executor.job.id, wrapped_future = self.job_executor)