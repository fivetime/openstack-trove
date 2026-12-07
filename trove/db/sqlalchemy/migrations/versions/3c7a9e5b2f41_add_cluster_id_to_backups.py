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

"""add cluster_id to backups

A backup of a cluster is taken on one of its members (instance_id) and
belongs to the cluster: the members change, the cluster's backups and
their chain stay the cluster's.

Revision ID: 3c7a9e5b2f41
Revises: 8e1b4c7a2d65
Create Date: 2026-12-07 08:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '3c7a9e5b2f41'
down_revision: Union[str, None] = '8e1b4c7a2d65'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('backups',
                  sa.Column('cluster_id', sa.String(36), nullable=True))
    op.create_index('backups_cluster_id', 'backups', ['cluster_id'])


def downgrade() -> None:
    op.drop_index('backups_cluster_id', table_name='backups')
    op.drop_column('backups', 'cluster_id')
