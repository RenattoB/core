from functools import (
    partial, 
    update_wrapper,
)
from omegaconf import OmegaConf as oc

from qapybara.validators import semaphore

from pycolines.core.utils.catalogs import get_current_conf

from src.utils.validations.generic import counts_per_country

counts_per_country = semaphore.green(always=True)(
    update_wrapper(partial(
        counts_per_country,
        country_list = [
            k
            for k, v
            in oc.to_container(get_current_conf().countries, resolve=True).items()
            if v['active']
        ],
        min_count_val = 1000, # arbitrary
        country_col = "pais_cd",
    ),counts_per_country)
)