SELECT set_config('hubsync.applying', 'on', true),
       set_config('work_mem', $1, true),
       set_config('standard_conforming_strings', 'on', true)
