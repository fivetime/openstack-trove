# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""The deletes that were begun and are not finished.

A delete waits a while for the compute server to go
(``server_delete_time_out``) and for the volumes after it. Nova may take
longer, for a host that is slow or out of reach, and Cinder and the message
bus may fail for a time. The instance then stays in its DELETING task, with
what is left of it. This looks for such instances and deletes what is left
again, in one step without a wait for Nova, until nothing is; only then is the
instance deleted. A cluster is deleted once its last member is.

The task managers all look: the one that makes the task its own
(``ownership.claim``) does the step.
"""

import datetime
import threading

from oslo_log import log as logging
from sqlalchemy.sql import expression

from trove.cluster.models import DBCluster
from trove.cluster.tasks import ClusterTasks
from trove.common import cfg
from trove.common import context as trove_context
from trove.common import exception
from trove.common import timeutils
from trove.instance.models import DBInstance
from trove.instance.models import save_instance_fault
from trove.instance.tasks import InstanceTasks
from trove.taskmanager import models
from trove.taskmanager import ownership

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

_running = threading.Lock()


def scan():
    """One look, on a thread of its own: Nova and Cinder may be slow to
    answer, and the other periodic tasks are not to wait for them. Nothing
    is done while the look before is still under way.
    """
    if not _running.acquire(blocking=False):
        LOG.debug("The look for unfinished deletes before is under way.")
        return None

    def run():
        try:
            finish_all()
        except Exception:
            LOG.exception("The look for unfinished deletes failed.")
        finally:
            _running.release()

    try:
        thread = threading.Thread(target=run, name='finish-deletes',
                                  daemon=True)
        thread.start()
    except Exception:
        _running.release()
        raise
    return thread


def _unfinished(model, task):
    """(id, tenant, when the delete was asked) of what no task manager works
    on. A delete asked a moment ago may still be on its way to one.
    """
    before = timeutils.utcnow() - datetime.timedelta(
        seconds=CONF.delete_retry_interval)
    with model.query() as query:
        rows = query.filter(
            model.deleted == expression.false(),
            model.task_id == task.code,
            model.task_owner.is_(None),
            model.updated < before).all()
    return [(row.id, row.tenant_id, row.updated) for row in rows]


def finish_all():
    for kind, model, task, finish in (
            ('instance', DBInstance, InstanceTasks.DELETING,
             _finish_instance),
            # After the instances: the members may just have gone.
            ('cluster', DBCluster, ClusterTasks.DELETING, _finish_cluster)):
        for target_id, tenant_id, asked_at in _unfinished(model, task):
            if not ownership.claim(kind, target_id):
                continue
            try:
                finish(trove_context.TroveContext(project_id=tenant_id,
                                                  is_admin=True),
                       target_id, asked_at)
            except Exception as ex:
                if model.find_by(id=target_id).deleted:
                    # By the task manager that was asked again.
                    LOG.info("The %s %s was deleted meanwhile.", kind,
                             target_id)
                    continue
                LOG.exception("Failed to finish the delete of %s %s.", kind,
                              target_id)
                if kind == 'instance':
                    _check_stuck(target_id, asked_at, [str(ex)])
            finally:
                ownership.let_go(kind, target_id)


def _finish_instance(context, instance_id, asked_at):
    try:
        instance = models.BuiltInstanceTasks.load(context, instance_id)
    except exception.UnprocessableEntity:
        # Its server is gone.
        instance = models.FreshInstanceTasks.load(context, instance_id)
    left = instance.delete_async(asked_at=asked_at)
    if left:
        _check_stuck(instance_id, asked_at, left)
    else:
        LOG.info("Finished the delete of instance %s.", instance_id)


def _check_stuck(instance_id, asked_at, left):
    age = (timeutils.utcnow() - asked_at).total_seconds()
    if age < CONF.delete_stuck_after:
        return
    left = ', '.join(left)
    LOG.error("Delete stuck: instance %(id)s is being deleted for %(age)d s, "
              "left: %(left)s",
              {'id': instance_id, 'age': age, 'left': left})
    save_instance_fault(instance_id, "The delete is not finished; it is "
                        "tried again.", "Left: %s" % left)


def _finish_cluster(context, cluster_id, asked_at):
    if models.cluster_has_members(cluster_id):
        return
    models.set_cluster_deleted(cluster_id)
    LOG.info("Finished the delete of cluster %s.", cluster_id)
