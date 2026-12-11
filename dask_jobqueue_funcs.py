"""مولّد تلقائياً — مكتبة dask_jobqueue لـ APL.

مكتبة dask_jobqueue للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dask_jobqueue، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DASK_JOBQUEUE_FUNCS = {
    "داسك_جوبكويوي_إعداد_ريكونفيجور": "dask_jobqueue.config.reconfigure",
    "داسك_جوبكويوي_بس_PBS_جوب": "dask_jobqueue.pbs.PBSJob",
    "داسك_جوبكويوي_بس_PBS_كلوستير": "dask_jobqueue.pbs.PBSCluster",
    "داسك_جوبكويوي_بس_بس_فورمات_بايتات_سيل": "dask_jobqueue.pbs.pbs_format_bytes_ceil",
    "داسك_جوبكويوي_رونير_أساس_رونير": "dask_jobqueue.runner.BaseRunner",
    "داسك_جوبكويوي_رونير_أساس_رونير_أغلق": "dask_jobqueue.runner.BaseRunner.close",
    "داسك_جوبكويوي_رونير_أساس_رونير_بدء_ستشيدولير": "dask_jobqueue.runner.BaseRunner.start_scheduler",
    "داسك_جوبكويوي_رونير_أساس_رونير_بدء_وركير": "dask_jobqueue.runner.BaseRunner.start_worker",
    "داسك_جوبكويوي_رونير_أساس_رونير_جلب_رول": "dask_jobqueue.runner.BaseRunner.get_role",
    "داسك_جوبكويوي_رونير_أساس_رونير_جلب_ستشيدولير_ادريس": "dask_jobqueue.runner.BaseRunner.get_scheduler_address",
    "داسك_جوبكويوي_رونير_أساس_رونير_جلب_وركير_اسم": "dask_jobqueue.runner.BaseRunner.get_worker_name",
    "داسك_جوبكويوي_رونير_أساس_رونير_ضبط_ستشيدولير_ادريس": "dask_jobqueue.runner.BaseRunner.set_scheduler_address",
    "داسك_جوبكويوي_رونير_أساس_رونير_عند_ستشيدولير_بدء": "dask_jobqueue.runner.BaseRunner.on_scheduler_start",
    "داسك_جوبكويوي_رونير_أساس_رونير_عند_وركير_بدء": "dask_jobqueue.runner.BaseRunner.on_worker_start",
    "داسك_جوبكويوي_رونير_أساس_رونير_قبل_ستشيدولير_بدء": "dask_jobqueue.runner.BaseRunner.before_scheduler_start",
    "داسك_جوبكويوي_رونير_أساس_رونير_قبل_كلينت_بدء": "dask_jobqueue.runner.BaseRunner.before_client_start",
    "داسك_جوبكويوي_رونير_أساس_رونير_قبل_وركير_بدء": "dask_jobqueue.runner.BaseRunner.before_worker_start",
    "داسك_جوبكويوي_رونير_اسينك_رونير": "dask_jobqueue.runner.AsyncRunner",
    "داسك_جوبكويوي_رونير_اسينك_رونير_جلب_رول": "dask_jobqueue.runner.AsyncRunner.get_role",
    "داسك_جوبكويوي_رونير_اسينك_رونير_جلب_ستشيدولير_ادريس": "dask_jobqueue.runner.AsyncRunner.get_scheduler_address",
    "داسك_جوبكويوي_رونير_اسينك_رونير_ضبط_ستشيدولير_ادريس": "dask_jobqueue.runner.AsyncRunner.set_scheduler_address",
    "داسك_جوبكويوي_رونير_اسينك_كوم_ورلد": "dask_jobqueue.runner.AsyncCommWorld",
    "داسك_جوبكويوي_رونير_رول": "dask_jobqueue.runner.Role",
    "داسك_جوبكويوي_سج_SGE_جوب": "dask_jobqueue.sge.SGEJob",
    "داسك_جوبكويوي_سج_SGE_كلوستير": "dask_jobqueue.sge.SGECluster",
    "داسك_جوبكويوي_سلورم_SLURM_جوب": "dask_jobqueue.slurm.SLURMJob",
    "داسك_جوبكويوي_سلورم_SLURM_رونير": "dask_jobqueue.slurm.SLURMRunner",
    "داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_رول": "dask_jobqueue.slurm.SLURMRunner.get_role",
    "داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_ستشيدولير_ادريس": "dask_jobqueue.slurm.SLURMRunner.get_scheduler_address",
    "داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_وركير_اسم": "dask_jobqueue.slurm.SLURMRunner.get_worker_name",
    "داسك_جوبكويوي_سلورم_SLURM_رونير_ضبط_ستشيدولير_ادريس": "dask_jobqueue.slurm.SLURMRunner.set_scheduler_address",
    "داسك_جوبكويوي_سلورم_SLURM_كلوستير": "dask_jobqueue.slurm.SLURMCluster",
    "داسك_جوبكويوي_سلورم_سلورم_فورمات_بايتات_سيل": "dask_jobqueue.slurm.slurm_format_bytes_ceil",
    "داسك_جوبكويوي_سلورم_ورلد_تو_سمال_استثناء": "dask_jobqueue.slurm.WorldTooSmallException",
    "داسك_جوبكويوي_كور_جوب": "dask_jobqueue.core.Job",
    "داسك_جوبكويوي_كور_جوب_أغلق": "dask_jobqueue.core.Job.close",
    "داسك_جوبكويوي_كور_جوب_افتراضي_إعداد_اسم": "dask_jobqueue.core.Job.default_config_name",
    "داسك_جوبكويوي_كور_جوب_بدء": "dask_jobqueue.core.Job.start",
    "داسك_جوبكويوي_كور_جوب_جوب_سكريبت": "dask_jobqueue.core.Job.job_script",
    "داسك_جوبكويوي_كور_جوب_جوب_ملف": "dask_jobqueue.core.Job.job_file",
    "داسك_جوبكويوي_كور_جوب_كويوي_كلوستير": "dask_jobqueue.core.JobQueueCluster",
    "داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_ادابت": "dask_jobqueue.core.JobQueueCluster.adapt",
    "داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_جوب_سكريبت": "dask_jobqueue.core.JobQueueCluster.job_script",
    "داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_سكال": "dask_jobqueue.core.JobQueueCluster.scale",
    "داسك_جوبكويوي_لسف_LSF_جوب": "dask_jobqueue.lsf.LSFJob",
    "داسك_جوبكويوي_لسف_LSF_كلوستير": "dask_jobqueue.lsf.LSFCluster",
    "داسك_جوبكويوي_لسف_لسف_ديتيكت_ونيتس": "dask_jobqueue.lsf.lsf_detect_units",
    "داسك_جوبكويوي_لسف_لسف_فورمات_بايتات_سيل": "dask_jobqueue.lsf.lsf_format_bytes_ceil",
    "داسك_جوبكويوي_لوكال_لوكال_جوب": "dask_jobqueue.local.LocalJob",
    "داسك_جوبكويوي_لوكال_لوكال_كلوستير": "dask_jobqueue.local.LocalCluster",
    "داسك_جوبكويوي_موب_موب_جوب": "dask_jobqueue.moab.MoabJob",
    "داسك_جوبكويوي_موب_موب_كلوستير": "dask_jobqueue.moab.MoabCluster",
    "داسك_جوبكويوي_هتكوندور_HT_كوندور_جوب": "dask_jobqueue.htcondor.HTCondorJob",
    "داسك_جوبكويوي_هتكوندور_HT_كوندور_جوب_جوب_سكريبت": "dask_jobqueue.htcondor.HTCondorJob.job_script",
    "داسك_جوبكويوي_هتكوندور_HT_كوندور_كلوستير": "dask_jobqueue.htcondor.HTCondorCluster",
    "داسك_جوبكويوي_هتكوندور_كوت_ارجومينتس": "dask_jobqueue.htcondor.quote_arguments",
    "داسك_جوبكويوي_هتكوندور_كوت_ينفيرونمينت": "dask_jobqueue.htcondor.quote_environment",
    "داسك_جوبكويوي_ور_OAR_جوب": "dask_jobqueue.oar.OARJob",
    "داسك_جوبكويوي_ور_OAR_كلوستير": "dask_jobqueue.oar.OARCluster",
    "داسك_جوبكويوي_ور_ريتورن_آخر_جوب_بروبيرتي": "dask_jobqueue.oar.return_last_job_property",
}

DASK_JOBQUEUE_CONSTS = {
}

IMPORT_MODULES = ['dask_jobqueue', 'dask_jobqueue.config', 'dask_jobqueue.core', 'dask_jobqueue.htcondor', 'dask_jobqueue.local', 'dask_jobqueue.lsf', 'dask_jobqueue.moab', 'dask_jobqueue.oar', 'dask_jobqueue.pbs', 'dask_jobqueue.runner', 'dask_jobqueue.sge', 'dask_jobqueue.slurm']
IMPORT_CHECK = r"(?<![\w.])(?:dask_jobqueue)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DASK_JOBQUEUE_HELP = [
    "# dask_jobqueue - مكتبة dask_jobqueue للغة APL",
]

_DASK_JOBQUEUE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dask_jobqueue_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DASK_JOBQUEUE_CONSTS:
        return DASK_JOBQUEUE_CONSTS[word]
    if word in DASK_JOBQUEUE_FUNCS:
        return DASK_JOBQUEUE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DASK_JOBQUEUE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DASK_JOBQUEUE_TOKEN.sub(_dask_jobqueue_replace, text)
