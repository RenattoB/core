from functools import (
    partial, 
    update_wrapper,
)

# importing pre-designed validation
from src.utils.validations.engines import counts_per_country

counts_per_country = update_wrapper(
    partial(
        counts_per_country,
        extra_counts={
            "cliente_id":{
                "distinct": True,
                "min_count_val": 0,
            },
            "ruta_id":{
                "distinct": True,
                "min_count_val": 0,
            },
            "material_id":{
                "distinct": True,
                "min_count_val": 0,
            }
        }
    ),
    counts_per_country
)