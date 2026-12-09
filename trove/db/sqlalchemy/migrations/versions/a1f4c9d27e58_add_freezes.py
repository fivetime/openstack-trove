# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""add freezes and frozen_instances

A freeze (``trove.common.freeze``): one row per frozen group, a cluster
or an instance with its replicas, and one row per frozen instance with
the security groups its ports had before.

Revision ID: a1f4c9d27e58
Revises: 3c7a9e5b2f41
Create Date: 2026-12-09 12:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'a1f4c9d27e58'
down_revision: Union[str, None] = '3c7a9e5b2f41'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'freezes',
        sa.Column('id', sa.String(36), primary_key=True, nullable=False),
        sa.Column('group_type', sa.String(16), nullable=False),
        sa.Column('group_id', sa.String(36), nullable=False),
        sa.Column('tenant_id', sa.String(36), nullable=True),
        sa.Column('state', sa.String(16), nullable=False),
        sa.Column('reason', sa.String(255), nullable=True),
        sa.Column('security_group_id', sa.String(36), nullable=True),
        sa.Column('created', sa.DateTime(), nullable=True),
        sa.Column('updated', sa.DateTime(), nullable=True),
        sa.UniqueConstraint('group_id', name='uniq_freezes0group_id'),
    )
    op.create_table(
        'frozen_instances',
        sa.Column('id', sa.String(36), primary_key=True, nullable=False),
        sa.Column('freeze_id', sa.String(36), nullable=False),
        sa.Column('ports', sa.Text(), nullable=True),
        sa.Column('created', sa.DateTime(), nullable=True),
        sa.Column('updated', sa.DateTime(), nullable=True),
    )
    op.create_index('frozen_instances_freeze_id', 'frozen_instances',
                    ['freeze_id'])


def downgrade() -> None:
    op.drop_index('frozen_instances_freeze_id', 'frozen_instances')
    op.drop_table('frozen_instances')
    op.drop_table('freezes')
