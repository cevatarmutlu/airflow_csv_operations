from utils.transform import ods_to_stg
from utils.transform import stg_to_dwh

transform_funcs = dict(**ods_to_stg.transform_funcs, **stg_to_dwh.transform_funcs)