Last updated: 2026-12-11

# مكتبة dask_jobqueue للغة APL

مكتبة dask_jobqueue للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `dask_jobqueue`.

## التثبيت

```
عمار مكتبة تحميل dask_jobqueue
```

أو من داخل مشروعك:

```apl
استورد dask_jobqueue
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `dask_jobqueue`، فلازم تكون متسطبة:

```
pip install dask-jobqueue
```

## الكلمات اللي بتضيفها

**60 عنصراً عربياً** (الدوال: 60، الثوابت: 0).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `داسك_جوبكويوي_إعداد_ريكونفيجور` | `dask_jobqueue.config.reconfigure` | دالة |
| `داسك_جوبكويوي_بس_PBS_جوب` | `dask_jobqueue.pbs.PBSJob` | دالة |
| `داسك_جوبكويوي_بس_PBS_كلوستير` | `dask_jobqueue.pbs.PBSCluster` | دالة |
| `داسك_جوبكويوي_بس_بس_فورمات_بايتات_سيل` | `dask_jobqueue.pbs.pbs_format_bytes_ceil` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير` | `dask_jobqueue.runner.BaseRunner` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_أغلق` | `dask_jobqueue.runner.BaseRunner.close` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_بدء_ستشيدولير` | `dask_jobqueue.runner.BaseRunner.start_scheduler` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_بدء_وركير` | `dask_jobqueue.runner.BaseRunner.start_worker` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_جلب_رول` | `dask_jobqueue.runner.BaseRunner.get_role` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_جلب_ستشيدولير_ادريس` | `dask_jobqueue.runner.BaseRunner.get_scheduler_address` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_جلب_وركير_اسم` | `dask_jobqueue.runner.BaseRunner.get_worker_name` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_ضبط_ستشيدولير_ادريس` | `dask_jobqueue.runner.BaseRunner.set_scheduler_address` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_عند_ستشيدولير_بدء` | `dask_jobqueue.runner.BaseRunner.on_scheduler_start` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_عند_وركير_بدء` | `dask_jobqueue.runner.BaseRunner.on_worker_start` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_قبل_ستشيدولير_بدء` | `dask_jobqueue.runner.BaseRunner.before_scheduler_start` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_قبل_كلينت_بدء` | `dask_jobqueue.runner.BaseRunner.before_client_start` | دالة |
| `داسك_جوبكويوي_رونير_أساس_رونير_قبل_وركير_بدء` | `dask_jobqueue.runner.BaseRunner.before_worker_start` | دالة |
| `داسك_جوبكويوي_رونير_اسينك_رونير` | `dask_jobqueue.runner.AsyncRunner` | دالة |
| `داسك_جوبكويوي_رونير_اسينك_رونير_جلب_رول` | `dask_jobqueue.runner.AsyncRunner.get_role` | دالة |
| `داسك_جوبكويوي_رونير_اسينك_رونير_جلب_ستشيدولير_ادريس` | `dask_jobqueue.runner.AsyncRunner.get_scheduler_address` | دالة |
| `داسك_جوبكويوي_رونير_اسينك_رونير_ضبط_ستشيدولير_ادريس` | `dask_jobqueue.runner.AsyncRunner.set_scheduler_address` | دالة |
| `داسك_جوبكويوي_رونير_اسينك_كوم_ورلد` | `dask_jobqueue.runner.AsyncCommWorld` | دالة |
| `داسك_جوبكويوي_رونير_رول` | `dask_jobqueue.runner.Role` | دالة |
| `داسك_جوبكويوي_سج_SGE_جوب` | `dask_jobqueue.sge.SGEJob` | دالة |
| `داسك_جوبكويوي_سج_SGE_كلوستير` | `dask_jobqueue.sge.SGECluster` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_جوب` | `dask_jobqueue.slurm.SLURMJob` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_رونير` | `dask_jobqueue.slurm.SLURMRunner` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_رول` | `dask_jobqueue.slurm.SLURMRunner.get_role` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_ستشيدولير_ادريس` | `dask_jobqueue.slurm.SLURMRunner.get_scheduler_address` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_رونير_جلب_وركير_اسم` | `dask_jobqueue.slurm.SLURMRunner.get_worker_name` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_رونير_ضبط_ستشيدولير_ادريس` | `dask_jobqueue.slurm.SLURMRunner.set_scheduler_address` | دالة |
| `داسك_جوبكويوي_سلورم_SLURM_كلوستير` | `dask_jobqueue.slurm.SLURMCluster` | دالة |
| `داسك_جوبكويوي_سلورم_سلورم_فورمات_بايتات_سيل` | `dask_jobqueue.slurm.slurm_format_bytes_ceil` | دالة |
| `داسك_جوبكويوي_سلورم_ورلد_تو_سمال_استثناء` | `dask_jobqueue.slurm.WorldTooSmallException` | دالة |
| `داسك_جوبكويوي_كور_جوب` | `dask_jobqueue.core.Job` | دالة |
| `داسك_جوبكويوي_كور_جوب_أغلق` | `dask_jobqueue.core.Job.close` | دالة |
| `داسك_جوبكويوي_كور_جوب_افتراضي_إعداد_اسم` | `dask_jobqueue.core.Job.default_config_name` | دالة |
| `داسك_جوبكويوي_كور_جوب_بدء` | `dask_jobqueue.core.Job.start` | دالة |
| `داسك_جوبكويوي_كور_جوب_جوب_سكريبت` | `dask_jobqueue.core.Job.job_script` | دالة |
| `داسك_جوبكويوي_كور_جوب_جوب_ملف` | `dask_jobqueue.core.Job.job_file` | دالة |
| `داسك_جوبكويوي_كور_جوب_كويوي_كلوستير` | `dask_jobqueue.core.JobQueueCluster` | دالة |
| `داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_ادابت` | `dask_jobqueue.core.JobQueueCluster.adapt` | دالة |
| `داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_جوب_سكريبت` | `dask_jobqueue.core.JobQueueCluster.job_script` | دالة |
| `داسك_جوبكويوي_كور_جوب_كويوي_كلوستير_سكال` | `dask_jobqueue.core.JobQueueCluster.scale` | دالة |
| `داسك_جوبكويوي_لسف_LSF_جوب` | `dask_jobqueue.lsf.LSFJob` | دالة |
| `داسك_جوبكويوي_لسف_LSF_كلوستير` | `dask_jobqueue.lsf.LSFCluster` | دالة |
| `داسك_جوبكويوي_لسف_لسف_ديتيكت_ونيتس` | `dask_jobqueue.lsf.lsf_detect_units` | دالة |
| `داسك_جوبكويوي_لسف_لسف_فورمات_بايتات_سيل` | `dask_jobqueue.lsf.lsf_format_bytes_ceil` | دالة |
| `داسك_جوبكويوي_لوكال_لوكال_جوب` | `dask_jobqueue.local.LocalJob` | دالة |
| `داسك_جوبكويوي_لوكال_لوكال_كلوستير` | `dask_jobqueue.local.LocalCluster` | دالة |
| `داسك_جوبكويوي_موب_موب_جوب` | `dask_jobqueue.moab.MoabJob` | دالة |
| `داسك_جوبكويوي_موب_موب_كلوستير` | `dask_jobqueue.moab.MoabCluster` | دالة |
| `داسك_جوبكويوي_هتكوندور_HT_كوندور_جوب` | `dask_jobqueue.htcondor.HTCondorJob` | دالة |
| `داسك_جوبكويوي_هتكوندور_HT_كوندور_جوب_جوب_سكريبت` | `dask_jobqueue.htcondor.HTCondorJob.job_script` | دالة |
| `داسك_جوبكويوي_هتكوندور_HT_كوندور_كلوستير` | `dask_jobqueue.htcondor.HTCondorCluster` | دالة |
| `داسك_جوبكويوي_هتكوندور_كوت_ارجومينتس` | `dask_jobqueue.htcondor.quote_arguments` | دالة |
| `داسك_جوبكويوي_هتكوندور_كوت_ينفيرونمينت` | `dask_jobqueue.htcondor.quote_environment` | دالة |
| `داسك_جوبكويوي_ور_OAR_جوب` | `dask_jobqueue.oar.OARJob` | دالة |
| `داسك_جوبكويوي_ور_OAR_كلوستير` | `dask_jobqueue.oar.OARCluster` | دالة |
| `داسك_جوبكويوي_ور_ريتورن_آخر_جوب_بروبيرتي` | `dask_jobqueue.oar.return_last_job_property` | دالة |
