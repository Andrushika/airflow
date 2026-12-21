# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import pytest
from ci.images.check_dependency_files import check_recorded_files_exist


@pytest.mark.parametrize("digest", ["sha256=digest", ""])
def test_sync_must_preserve_files_owned_by_a_remaining_distribution(tmp_path, digest):
    record = tmp_path / "kerberos-1.0.dist-info/RECORD"
    record.parent.mkdir()
    record.write_text(f"\nkerberos.so,{digest},1\n__pycache__/module.pyc,,\n", encoding="utf-8")
    shared_file = tmp_path / "kerberos.so"
    shared_file.touch()
    check_recorded_files_exist(tmp_path)

    shared_file.unlink()
    with pytest.raises(FileNotFoundError, match=r"kerberos-1\.0\.dist-info is missing kerberos\.so"):
        check_recorded_files_exist(tmp_path)


def test_sync_requires_distribution_records(tmp_path):
    with pytest.raises(FileNotFoundError, match="No distribution records found"):
        check_recorded_files_exist(tmp_path)
