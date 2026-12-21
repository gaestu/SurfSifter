"""OS artifacts models for Qt table views."""

from .app_execution_model import AppExecutionModel
from .appcompatcache_model import AppCompatCacheModel
from .jump_lists_model import JumpListsTableModel
from .indicators import IndicatorsTableModel
from .installed_software_model import InstalledSoftwareModel
from .shellbags_model import ShellbagsModel
from .user_activity_model import UserActivityModel

__all__ = [
    "AppCompatCacheModel",
    "AppExecutionModel",
    "JumpListsTableModel",
    "IndicatorsTableModel",
    "InstalledSoftwareModel",
    "ShellbagsModel",
    "UserActivityModel",
]
