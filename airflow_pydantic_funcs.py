"""مولّد تلقائياً — مكتبة airflow_pydantic لـ APL.

مكتبة airflow_pydantic للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية airflow_pydantic، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIRFLOW_PYDANTIC_FUNCS = {
    "يرفلو_بيدانتيك_سينسورس_أساس_أساس_سينسور_ارجس": "airflow_pydantic.sensors.base.BaseSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_باش_باش_سينسور": "airflow_pydantic.sensors.bash.BashSensor",
    "يرفلو_بيدانتيك_سينسورس_باش_باش_سينسور_ارجس": "airflow_pydantic.sensors.bash.BashSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_باش_باش_سينسور_ارجس_فاليدات_باش_كوماند": "airflow_pydantic.sensors.bash.BashSensorArgs.validate_bash_command",
    "يرفلو_بيدانتيك_سينسورس_باش_باش_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.bash.BashSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_بيثون_بيثون_سينسور": "airflow_pydantic.sensors.python.PythonSensor",
    "يرفلو_بيدانتيك_سينسورس_بيثون_بيثون_سينسور_ارجس": "airflow_pydantic.sensors.python.PythonSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_بيثون_بيثون_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.python.PythonSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور": "airflow_pydantic.sensors.datetime.DateTimeSensor",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور_ارجس": "airflow_pydantic.sensors.datetime.DateTimeSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور_اسينك": "airflow_pydantic.sensors.datetime.DateTimeSensorAsync",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور_اسينك_ارجس": "airflow_pydantic.sensors.datetime.DateTimeSensorAsyncArgs",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور_اسينك_فاليدات_وبيراتور": "airflow_pydantic.sensors.datetime.DateTimeSensorAsync.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_تاريخ_ووقت_تاريخ_وقت_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.datetime.DateTimeSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_انتظار_سينسور": "airflow_pydantic.sensors.timedelta.WaitSensor",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_انتظار_سينسور_ارجس": "airflow_pydantic.sensors.timedelta.WaitSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_انتظار_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.timedelta.WaitSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_وقت_فرق_سينسور": "airflow_pydantic.sensors.timedelta.TimeDeltaSensor",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_وقت_فرق_سينسور_ارجس": "airflow_pydantic.sensors.timedelta.TimeDeltaSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_فرق_زمني_وقت_فرق_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.timedelta.TimeDeltaSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_فيليسيستيم_ملف_سينسور": "airflow_pydantic.sensors.filesystem.FileSensor",
    "يرفلو_بيدانتيك_سينسورس_فيليسيستيم_ملف_سينسور_ارجس": "airflow_pydantic.sensors.filesystem.FileSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_فيليسيستيم_ملف_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.filesystem.FileSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_وقت_وقت_سينسور": "airflow_pydantic.sensors.time.TimeSensor",
    "يرفلو_بيدانتيك_سينسورس_وقت_وقت_سينسور_ارجس": "airflow_pydantic.sensors.time.TimeSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_وقت_وقت_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.time.TimeSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_ويكدي_يوم_من_أسبوع_سينسور": "airflow_pydantic.sensors.weekday.DayOfWeekSensor",
    "يرفلو_بيدانتيك_سينسورس_ويكدي_يوم_من_أسبوع_سينسور_ارجس": "airflow_pydantic.sensors.weekday.DayOfWeekSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_ويكدي_يوم_من_أسبوع_سينسور_ارجس_فاليدات_أسبوع_يوم": "airflow_pydantic.sensors.weekday.DayOfWeekSensorArgs.validate_week_day",
    "يرفلو_بيدانتيك_سينسورس_ويكدي_يوم_من_أسبوع_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.weekday.DayOfWeekSensor.validate_operator",
    "يرفلو_بيدانتيك_سينسورس_يكستيرنال_تاسك_يكستيرنال_تاسك_سينسور": "airflow_pydantic.sensors.external_task.ExternalTaskSensor",
    "يرفلو_بيدانتيك_سينسورس_يكستيرنال_تاسك_يكستيرنال_تاسك_سينسور_ارجس": "airflow_pydantic.sensors.external_task.ExternalTaskSensorArgs",
    "يرفلو_بيدانتيك_سينسورس_يكستيرنال_تاسك_يكستيرنال_تاسك_سينسور_فاليدات_وبيراتور": "airflow_pydantic.sensors.external_task.ExternalTaskSensor.validate_operator",
    "يرفلو_بيدانتيك_كور_أساس_أساس_موديل": "airflow_pydantic.core.base.BaseModel",
    "يرفلو_بيدانتيك_كور_أساس_أساس_موديل_موديل_فرّغ": "airflow_pydantic.core.base.BaseModel.model_dump",
    "يرفلو_بيدانتيك_كور_أساس_أساس_موديل_موديل_فرّغ_جسون": "airflow_pydantic.core.base.BaseModel.model_dump_json",
    "يرفلو_بيدانتيك_كور_إعادة_محاولة_إعادة_محاولة_رول": "airflow_pydantic.core.retry.RetryRule",
    "يرفلو_بيدانتيك_كور_إعادة_محاولة_استثناء_إعادة_محاولة_بوليسي": "airflow_pydantic.core.retry.ExceptionRetryPolicy",
    "يرفلو_بيدانتيك_كور_إعادة_محاولة_استثناء_إعادة_محاولة_بوليسي_ينستانتيات": "airflow_pydantic.core.retry.ExceptionRetryPolicy.instantiate",
    "يرفلو_بيدانتيك_كور_إعادة_محاولة_سلسلة_إعادة_محاولة_بوليسي": "airflow_pydantic.core.retry.ChainRetryPolicy",
    "يرفلو_بيدانتيك_كور_إعادة_محاولة_سلسلة_إعادة_محاولة_بوليسي_ينستانتيات": "airflow_pydantic.core.retry.ChainRetryPolicy.instantiate",
    "يرفلو_بيدانتيك_كور_تاسك_تاسك": "airflow_pydantic.core.task.Task",
    "يرفلو_بيدانتيك_كور_تاسك_تاسك_ارجس": "airflow_pydantic.core.task.TaskArgs",
    "يرفلو_بيدانتيك_كور_تاسك_تاسك_ارجس_ينستانتيات_كوارجس": "airflow_pydantic.core.task.TaskArgs.instantiate_kwargs",
    "يرفلو_بيدانتيك_كور_تاسك_تاسك_ضبط_دونستريم": "airflow_pydantic.core.task.Task.set_downstream",
    "يرفلو_بيدانتيك_كور_تاسك_تاسك_ضبط_وبستريم": "airflow_pydantic.core.task.Task.set_upstream",
    "يرفلو_بيدانتيك_كور_تاسك_جمّع_تاسك_جمّع": "airflow_pydantic.core.task_group.TaskGroup",
    "يرفلو_بيدانتيك_كور_تاسك_جمّع_تاسك_جمّع_ينستانتيات": "airflow_pydantic.core.task_group.TaskGroup.instantiate",
    "يرفلو_بيدانتيك_كور_تاسك_جمّع_تاسك_لوب": "airflow_pydantic.core.task_group.TaskLoop",
    "يرفلو_بيدانتيك_كور_داج_داج": "airflow_pydantic.core.dag.Dag",
    "يرفلو_بيدانتيك_كور_داج_داج_ارجس": "airflow_pydantic.core.dag.DagArgs",
    "يرفلو_بيدانتيك_كور_ريندير_تاسك_تاسك_ريندير_ميكسين": "airflow_pydantic.core.render.task.TaskRenderMixin",
    "يرفلو_بيدانتيك_كور_ريندير_تاسك_تاسك_ريندير_ميكسين_ريندير": "airflow_pydantic.core.render.task.TaskRenderMixin.render",
    "يرفلو_بيدانتيك_كور_ريندير_تاسك_ريندير_أساس_تاسك_ارجس": "airflow_pydantic.core.render.task.render_base_task_args",
    "يرفلو_بيدانتيك_كور_ريندير_داج_داج_ريندير_ميكسين": "airflow_pydantic.core.render.dag.DagRenderMixin",
    "يرفلو_بيدانتيك_كور_ريندير_داج_داج_ريندير_ميكسين_ريندير": "airflow_pydantic.core.render.dag.DagRenderMixin.render",
    "يرفلو_بيدانتيك_كور_ريندير_وتيلس_ريندير_خطأ": "airflow_pydantic.core.render.utils.RenderError",
    "يرفلو_بيدانتيك_كور_ينستانتيات_تاسك_تاسك_ينستانتيات_ميكسين": "airflow_pydantic.core.instantiate.task.TaskInstantiateMixin",
    "يرفلو_بيدانتيك_كور_ينستانتيات_تاسك_تاسك_ينستانتيات_ميكسين_ينستانتيات": "airflow_pydantic.core.instantiate.task.TaskInstantiateMixin.instantiate",
    "يرفلو_بيدانتيك_كور_ينستانتيات_داج_داج_ينستانتيات_ميكسين": "airflow_pydantic.core.instantiate.dag.DagInstantiateMixin",
    "يرفلو_بيدانتيك_كور_ينستانتيات_داج_داج_ينستانتيات_ميكسين_ينستانتيات": "airflow_pydantic.core.instantiate.dag.DagInstantiateMixin.instantiate",
    "يرفلو_بيدانتيك_وتيلس_بارام_بارام_نوع": "airflow_pydantic.utils.param.ParamType",
    "يرفلو_بيدانتيك_وتيلس_باش_باش_كوماندس": "airflow_pydantic.utils.bash.BashCommands",
    "يرفلو_بيدانتيك_وتيلس_باش_ين_باش": "airflow_pydantic.utils.bash.in_bash",
    "يرفلو_بيدانتيك_وتيلس_بول_بول": "airflow_pydantic.utils.pool.Pool",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_فرق_بيانات_ينتيرفال_تيميتابل": "airflow_pydantic.utils.timetables.DeltaDataIntervalTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_فرق_بيانات_ينتيرفال_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.DeltaDataIntervalTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_فرق_تريجير_تيميتابل": "airflow_pydantic.utils.timetables.DeltaTriggerTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_فرق_تريجير_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.DeltaTriggerTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_كرون_بيانات_ينتيرفال_تيميتابل": "airflow_pydantic.utils.timetables.CronDataIntervalTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_كرون_بيانات_ينتيرفال_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.CronDataIntervalTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_كرون_تريجير_تيميتابل": "airflow_pydantic.utils.timetables.CronTriggerTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_كرون_تريجير_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.CronTriggerTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_مولتيبل_كرون_تريجير_تيميتابل": "airflow_pydantic.utils.timetables.MultipleCronTriggerTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_مولتيبل_كرون_تريجير_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.MultipleCronTriggerTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_يفينتس_تيميتابل": "airflow_pydantic.utils.timetables.EventsTimetable",
    "يرفلو_بيدانتيك_وتيلس_تيميتابليس_يفينتس_تيميتابل_ينستانك": "airflow_pydantic.utils.timetables.EventsTimetable.instance",
    "يرفلو_بيدانتيك_وتيلس_ريلاتيفيديلتا_ريلاتيف_فرق_نوع": "airflow_pydantic.utils.relativedelta.RelativeDeltaType",
    "يرفلو_بيدانتيك_وتيلس_ريلاتيفيديلتا_ويكدي_نوع": "airflow_pydantic.utils.relativedelta.WeekdayType",
    "يرفلو_بيدانتيك_وتيلس_سش_هوك_SSH_هوك_نوع": "airflow_pydantic.utils.ssh_hook.SSHHookType",
    "يرفلو_بيدانتيك_وتيلس_فاريابل_فاريابل": "airflow_pydantic.utils.variable.Variable",
    "يرفلو_بيدانتيك_وتيلس_فاريابل_فاريابل_جلب": "airflow_pydantic.utils.variable.Variable.get",
    "يرفلو_بيدانتيك_وتيلس_مسار_لينك": "airflow_pydantic.utils.path.link",
    "يرفلو_بيدانتيك_وتيلس_هوست_بينج": "airflow_pydantic.utils.host.ping",
    "يرفلو_بيدانتيك_وتيلس_ينف_ين_فيرتوالينف": "airflow_pydantic.utils.env.in_virtualenv",
    "يرفلو_بيدانتيك_وتيلس_ينف_ين_كوندا": "airflow_pydantic.utils.env.in_conda",
    "يرفلو_بيدانتيك_يرفلو_DAG": "airflow_pydantic.airflow.DAG",
    "يرفلو_بيدانتيك_يرفلو_HITL_برانتش_وبيراتور": "airflow_pydantic.airflow.HITLBranchOperator",
    "يرفلو_بيدانتيك_يرفلو_HITL_وبيراتور": "airflow_pydantic.airflow.HITLOperator",
    "يرفلو_بيدانتيك_يرفلو_HITL_ينتري_وبيراتور": "airflow_pydantic.airflow.HITLEntryOperator",
    "يرفلو_بيدانتيك_يرفلو_SSH_هوك": "airflow_pydantic.airflow.SSHHook",
    "يرفلو_بيدانتيك_يرفلو_SSH_وبيراتور": "airflow_pydantic.airflow.SSHOperator",
    "يرفلو_بيدانتيك_يرفلو_إنشاء_ور_حدّث_بول": "airflow_pydantic.airflow.create_or_update_pool",
    "يرفلو_بيدانتيك_يرفلو_ابروفال_وبيراتور": "airflow_pydantic.airflow.ApprovalOperator",
    "يرفلو_بيدانتيك_يرفلو_انتظار_سينسور": "airflow_pydantic.airflow.WaitSensor",
    "يرفلو_بيدانتيك_يرفلو_بارام": "airflow_pydantic.airflow.Param",
    "يرفلو_بيدانتيك_يرفلو_بارام_سيرياليز": "airflow_pydantic.airflow.Param.serialize",
    "يرفلو_بيدانتيك_يرفلو_باش_سينسور": "airflow_pydantic.airflow.BashSensor",
    "يرفلو_بيدانتيك_يرفلو_باش_وبيراتور": "airflow_pydantic.airflow.BashOperator",
    "يرفلو_بيدانتيك_يرفلو_برانتش_بيثون_فيرتوالينف_وبيراتور": "airflow_pydantic.airflow.BranchPythonVirtualenvOperator",
    "يرفلو_بيدانتيك_يرفلو_برانتش_بيثون_وبيراتور": "airflow_pydantic.airflow.BranchPythonOperator",
    "يرفلو_بيدانتيك_يرفلو_برانتش_تاريخ_وقت_وبيراتور": "airflow_pydantic.airflow.BranchDateTimeOperator",
    "يرفلو_بيدانتيك_يرفلو_برانتش_يكستيرنال_بيثون_وبيراتور": "airflow_pydantic.airflow.BranchExternalPythonOperator",
    "يرفلو_بيدانتيك_يرفلو_برانتش_يوم_من_أسبوع_وبيراتور": "airflow_pydantic.airflow.BranchDayOfWeekOperator",
    "يرفلو_بيدانتيك_يرفلو_بول": "airflow_pydantic.airflow.Pool",
    "يرفلو_بيدانتيك_يرفلو_بول_إنشاء_ور_حدّث_بول": "airflow_pydantic.airflow.Pool.create_or_update_pool",
    "يرفلو_بيدانتيك_يرفلو_بول_جلب_بول": "airflow_pydantic.airflow.Pool.get_pool",
    "يرفلو_بيدانتيك_يرفلو_بول_نوت_فاوند": "airflow_pydantic.airflow.PoolNotFound",
    "يرفلو_بيدانتيك_يرفلو_بيثون_سينسور": "airflow_pydantic.airflow.PythonSensor",
    "يرفلو_بيدانتيك_يرفلو_بيثون_فيرتوالينف_وبيراتور": "airflow_pydantic.airflow.PythonVirtualenvOperator",
    "يرفلو_بيدانتيك_يرفلو_بيثون_وبيراتور": "airflow_pydantic.airflow.PythonOperator",
    "يرفلو_بيدانتيك_يرفلو_تاريخ_وقت_سينسور": "airflow_pydantic.airflow.DateTimeSensor",
    "يرفلو_بيدانتيك_يرفلو_تاريخ_وقت_سينسور_اسينك": "airflow_pydantic.airflow.DateTimeSensorAsync",
    "يرفلو_بيدانتيك_يرفلو_تريجير_داج_شغّل_وبيراتور": "airflow_pydantic.airflow.TriggerDagRunOperator",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول": "airflow_pydantic.airflow.TriggerRule",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_كل_تريجيرس": "airflow_pydantic.airflow.TriggerRule.all_triggers",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_هل_فاليد": "airflow_pydantic.airflow.TriggerRule.is_valid",
    "يرفلو_بيدانتيك_يرفلو_جلب_بارسينج_كونتيكست": "airflow_pydantic.airflow.get_parsing_context",
    "يرفلو_بيدانتيك_يرفلو_جلب_بول": "airflow_pydantic.airflow.get_pool",
    "يرفلو_بيدانتيك_يرفلو_شورت_سيركويت_وبيراتور": "airflow_pydantic.airflow.ShortCircuitOperator",
    "يرفلو_بيدانتيك_يرفلو_فاريابل": "airflow_pydantic.airflow.Variable",
    "يرفلو_بيدانتيك_يرفلو_فاريابل_جلب": "airflow_pydantic.airflow.Variable.get",
    "يرفلو_بيدانتيك_يرفلو_فرق_بيانات_ينتيرفال_تيميتابل": "airflow_pydantic.airflow.DeltaDataIntervalTimetable",
    "يرفلو_بيدانتيك_يرفلو_فرق_تريجير_تيميتابل": "airflow_pydantic.airflow.DeltaTriggerTimetable",
    "يرفلو_بيدانتيك_يرفلو_كرون_بيانات_ينتيرفال_تيميتابل": "airflow_pydantic.airflow.CronDataIntervalTimetable",
    "يرفلو_بيدانتيك_يرفلو_كرون_تريجير_تيميتابل": "airflow_pydantic.airflow.CronTriggerTimetable",
    "يرفلو_بيدانتيك_يرفلو_ملف_سينسور": "airflow_pydantic.airflow.FileSensor",
    "يرفلو_بيدانتيك_يرفلو_مولتيبل_كرون_تريجير_تيميتابل": "airflow_pydantic.airflow.MultipleCronTriggerTimetable",
    "يرفلو_بيدانتيك_يرفلو_وقت_سينسور": "airflow_pydantic.airflow.TimeSensor",
    "يرفلو_بيدانتيك_يرفلو_وقت_فرق_سينسور": "airflow_pydantic.airflow.TimeDeltaSensor",
    "يرفلو_بيدانتيك_يرفلو_يرفلو_سكيب_استثناء": "airflow_pydantic.airflow.AirflowSkipException",
    "يرفلو_بيدانتيك_يرفلو_يرفلو_فيل_استثناء": "airflow_pydantic.airflow.AirflowFailException",
    "يرفلو_بيدانتيك_يرفلو_يفينتس_تيميتابل": "airflow_pydantic.airflow.EventsTimetable",
    "يرفلو_بيدانتيك_يرفلو_يكستيرنال_بيثون_وبيراتور": "airflow_pydantic.airflow.ExternalPythonOperator",
    "يرفلو_بيدانتيك_يرفلو_يكستيرنال_تاسك_سينسور": "airflow_pydantic.airflow.ExternalTaskSensor",
    "يرفلو_بيدانتيك_يرفلو_يكستيرنال_تاسك_ماركير": "airflow_pydantic.airflow.ExternalTaskMarker",
    "يرفلو_بيدانتيك_يرفلو_يمبتي_وبيراتور": "airflow_pydantic.airflow.EmptyOperator",
    "يرفلو_بيدانتيك_يرفلو_يميل_وبيراتور": "airflow_pydantic.airflow.EmailOperator",
    "يرفلو_بيدانتيك_يرفلو_يوم_من_أسبوع_سينسور": "airflow_pydantic.airflow.DayOfWeekSensor",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_إنشاء_كلين_داج_رونس": "airflow_pydantic.extras.common.clean.create_clean_dag_runs",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_إنشاء_كلين_داجس": "airflow_pydantic.extras.common.clean.create_clean_dags",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_إنشاء_كلين_داجس_اند_داج_رونس": "airflow_pydantic.extras.common.clean.create_clean_dags_and_dag_runs",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_داج_شغّل_كلين": "airflow_pydantic.extras.common.clean.DagRunClean",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_داج_كلين": "airflow_pydantic.extras.common.clean.DagClean",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_داج_كلين_تاسك": "airflow_pydantic.extras.common.clean.DagCleanTask",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_داج_كلين_تاسك_ارجس": "airflow_pydantic.extras.common.clean.DagCleanTaskArgs",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_داج_كلين_تاسك_فاليدات_وبيراتور": "airflow_pydantic.extras.common.clean.DagCleanTask.validate_operator",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_باس_تاسك": "airflow_pydantic.extras.common.operators.PassTask",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_باس_تاسك_ارجس": "airflow_pydantic.extras.common.operators.PassTaskArgs",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_سكيب_تاسك": "airflow_pydantic.extras.common.operators.SkipTask",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_سكيب_تاسك_ارجس": "airflow_pydantic.extras.common.operators.SkipTaskArgs",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_فيل_تاسك": "airflow_pydantic.extras.common.operators.FailTask",
    "يرفلو_بيدانتيك_يكستراس_كومون_وبيراتورس_فيل_تاسك_ارجس": "airflow_pydantic.extras.common.operators.FailTaskArgs",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_باس": "airflow_pydantic.extras.common.airflow_functions.pass_",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_سكيب": "airflow_pydantic.extras.common.airflow_functions.skip",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_فيل": "airflow_pydantic.extras.common.airflow_functions.fail",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_كلين_داج_رونس": "airflow_pydantic.extras.common.airflow_functions.clean_dag_runs",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_كلين_داج_رونس_ابي": "airflow_pydantic.extras.common.airflow_functions.clean_dag_runs_api",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_كلين_داجس": "airflow_pydantic.extras.common.airflow_functions.clean_dags",
    "يرفلو_بيدانتيك_يكستراس_كومون_يرفلو_فونكتيونس_كلين_داجس_ابي": "airflow_pydantic.extras.common.airflow_functions.clean_dags_api",
}

AIRFLOW_PYDANTIC_CONSTS = {
    "يرفلو_بيدانتيك_كور_أساس_TYPE_تشيكينج": "airflow_pydantic.core.base.TYPE_CHECKING",
    "يرفلو_بيدانتيك_كور_ريندير_تاسك_TYPE_تشيكينج": "airflow_pydantic.core.render.task.TYPE_CHECKING",
    "يرفلو_بيدانتيك_كور_ريندير_داج_TYPE_تشيكينج": "airflow_pydantic.core.render.dag.TYPE_CHECKING",
    "يرفلو_بيدانتيك_كور_ينستانتيات_تاسك_TYPE_تشيكينج": "airflow_pydantic.core.instantiate.task.TYPE_CHECKING",
    "يرفلو_بيدانتيك_كور_ينستانتيات_داج_TYPE_تشيكينج": "airflow_pydantic.core.instantiate.dag.TYPE_CHECKING",
    "يرفلو_بيدانتيك_يرفلو_TYPE_تشيكينج": "airflow_pydantic.airflow.TYPE_CHECKING",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ALL_DONE": "airflow_pydantic.airflow.TriggerRule.ALL_DONE",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ALL_DONE_SETUP_سوكسيس": "airflow_pydantic.airflow.TriggerRule.ALL_DONE_SETUP_SUCCESS",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ALL_سكيبيد": "airflow_pydantic.airflow.TriggerRule.ALL_SKIPPED",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ALL_سوكسيس": "airflow_pydantic.airflow.TriggerRule.ALL_SUCCESS",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ALL_فيليد": "airflow_pydantic.airflow.TriggerRule.ALL_FAILED",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_NONE_سكيبيد": "airflow_pydantic.airflow.TriggerRule.NONE_SKIPPED",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_NONE_فيليد": "airflow_pydantic.airflow.TriggerRule.NONE_FAILED",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_NONE_فيليد_MIN_ONE_سوكسيس": "airflow_pydantic.airflow.TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ONE_DONE": "airflow_pydantic.airflow.TriggerRule.ONE_DONE",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ONE_سوكسيس": "airflow_pydantic.airflow.TriggerRule.ONE_SUCCESS",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_ONE_فيليد": "airflow_pydantic.airflow.TriggerRule.ONE_FAILED",
    "يرفلو_بيدانتيك_يرفلو_تريجير_رول_دائماً": "airflow_pydantic.airflow.TriggerRule.ALWAYS",
    "يرفلو_بيدانتيك_يكستراس_كومون_كلين_TYPE_تشيكينج": "airflow_pydantic.extras.common.clean.TYPE_CHECKING",
}

IMPORT_MODULES = ['airflow_pydantic', 'airflow_pydantic.airflow', 'airflow_pydantic.core.base', 'airflow_pydantic.core.dag', 'airflow_pydantic.core.instantiate.dag', 'airflow_pydantic.core.instantiate.task', 'airflow_pydantic.core.render.dag', 'airflow_pydantic.core.render.task', 'airflow_pydantic.core.render.utils', 'airflow_pydantic.core.retry', 'airflow_pydantic.core.task', 'airflow_pydantic.core.task_group', 'airflow_pydantic.extras.balancer.balancer', 'airflow_pydantic.extras.balancer.host', 'airflow_pydantic.extras.balancer.pool_manager', 'airflow_pydantic.extras.balancer.port', 'airflow_pydantic.extras.balancer.query', 'airflow_pydantic.extras.common.airflow_functions', 'airflow_pydantic.extras.common.clean', 'airflow_pydantic.extras.common.operators', 'airflow_pydantic.operators.bash', 'airflow_pydantic.operators.datetime', 'airflow_pydantic.operators.email', 'airflow_pydantic.operators.empty', 'airflow_pydantic.operators.external_task', 'airflow_pydantic.operators.hitl', 'airflow_pydantic.operators.python', 'airflow_pydantic.operators.ssh', 'airflow_pydantic.operators.trigger', 'airflow_pydantic.operators.weekday', 'airflow_pydantic.sensors.base', 'airflow_pydantic.sensors.bash', 'airflow_pydantic.sensors.datetime', 'airflow_pydantic.sensors.external_task', 'airflow_pydantic.sensors.filesystem', 'airflow_pydantic.sensors.python', 'airflow_pydantic.sensors.time', 'airflow_pydantic.sensors.timedelta', 'airflow_pydantic.sensors.weekday', 'airflow_pydantic.utils.bash', 'airflow_pydantic.utils.env', 'airflow_pydantic.utils.host', 'airflow_pydantic.utils.param', 'airflow_pydantic.utils.path', 'airflow_pydantic.utils.pool', 'airflow_pydantic.utils.relativedelta', 'airflow_pydantic.utils.ssh_hook', 'airflow_pydantic.utils.timetables', 'airflow_pydantic.utils.variable']
IMPORT_CHECK = r"(?<![\w.])(?:airflow_pydantic)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIRFLOW_PYDANTIC_HELP = [
    "# airflow_pydantic - مكتبة airflow_pydantic للغة APL",
]

_AIRFLOW_PYDANTIC_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _airflow_pydantic_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIRFLOW_PYDANTIC_CONSTS:
        return AIRFLOW_PYDANTIC_CONSTS[word]
    if word in AIRFLOW_PYDANTIC_FUNCS:
        return AIRFLOW_PYDANTIC_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIRFLOW_PYDANTIC_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIRFLOW_PYDANTIC_TOKEN.sub(_airflow_pydantic_replace, text)
