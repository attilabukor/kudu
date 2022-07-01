// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "kudu/ranger-kms/ranger_kms_client.h"

#include <string>

#include "kudu/gutil/strings/substitute.h"
#include "kudu/util/easy_json.h"
#include "kudu/util/jsonreader.h"

using std::string;
using strings::Substitute;

namespace kudu {
namespace security {

Status RangerKMSClient::DecryptKey(const string& encrypted_key,
                                   const string& iv,
                                   const string& key_version,
                                   string* decrypted_key) {
  EasyJson payload;
  payload.Set("name", cluster_key_name_);
  payload.Set("iv", iv);
  payload.Set("material", encrypted_key);
  EasyCurl curl;
  curl.set_auth(CurlAuthType::SPNEGO);
  string url = Substitute("$0/kms/v1/keyversion/$1/_eek?eek_op=decrypt",
                          kms_url_, key_version);
  faststring resp;
  RETURN_NOT_OK(curl.PostToURL(url, payload.ToString(), &resp));
  JsonReader r(resp.ToString());
  RETURN_NOT_OK(r.Init());
  RETURN_NOT_OK(r.ExtractString(r.root(), "material", decrypted_key));
  return Status::OK();
}

Status RangerKMSClient::GenerateEncryptedServerKey(string* encrypted_key,
                                                   string* iv,
                                                   string* key_version) {
  EasyCurl curl;
  curl.set_auth(CurlAuthType::SPNEGO);
  string url = Substitute("$0/kms/v1/key/$1/_eek?eek_op=generate&num_keys=1",
                          kms_url_, cluster_key_name_);
  faststring resp;
  RETURN_NOT_OK(curl.FetchURL(url, &resp));
  JsonReader r(resp.ToString());
  RETURN_NOT_OK(r.Init());
  RETURN_NOT_OK(r.ExtractString(r.root(), "iv", iv));
  RETURN_NOT_OK(r.ExtractString(r.root(), "versionName", key_version));
  const rapidjson::Value* ekv;
  RETURN_NOT_OK(r.ExtractObject(r.root(), "encryptedKeyVersion", &ekv));
  RETURN_NOT_OK(r.ExtractString(ekv, "material", encrypted_key));
  return Status::OK();
}

} // namespace security
} // namespace kudu
