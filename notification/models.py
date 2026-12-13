from dataclasses import dataclass
from typing import Any, List, Optional

from database.models import SYSTEM_OWNER_ID


@dataclass
class NotificationDeliveryPlan:
    """Resolved notification settings for a matching run."""
    user_id: str
    enabled_channels: List[str]
    settings_snapshot: Any = None
    tenant_id: Optional[str] = None

    @property
    def selection_owner_id(self) -> str:
        """Legacy configured recipients can receive only system-owned selections."""
        return self.user_id if self.settings_snapshot is not None else SYSTEM_OWNER_ID
