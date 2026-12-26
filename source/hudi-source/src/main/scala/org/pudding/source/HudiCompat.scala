/*
 * Copyright 2024-2026 the spark-pudding authors
 *
 * Licensed under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pudding.source

import org.apache.hadoop.conf.Configuration
import org.apache.hudi.common.table.HoodieTableMetaClient

/**
 * Bridges Hudi table meta-client construction across the supported Hudi versions.
 *
 * Hudi 0.14 accepts a Hadoop `Configuration` in `Builder.setConf`, while Hudi 0.15 accepts a
 * `StorageConfiguration`. Both are single-argument methods with different erased parameter
 * types, so the overload is selected from the runtime signature.
 */
private[pudding] object HudiCompat {

  def metaClientBuilder(conf: Configuration): HoodieTableMetaClient.Builder = {
    val builder = HoodieTableMetaClient.builder()
    val setConf = builder.getClass.getMethods
      .find(method => method.getName == "setConf" && method.getParameterCount == 1)
      .getOrElse(throw new IllegalStateException("Hudi meta client builder has no setConf"))
    val parameterType = setConf.getParameterTypes()(0)
    val argument: AnyRef =
      if (parameterType.isAssignableFrom(classOf[Configuration])) {
        conf
      } else {
        // scalastyle:off classforname
        val storageConfig =
          Class.forName("org.apache.hudi.storage.hadoop.HadoopStorageConfiguration")
        // scalastyle:on classforname
        storageConfig.getConstructor(classOf[Configuration])
          .newInstance(conf)
          .asInstanceOf[AnyRef]
      }
    setConf.invoke(builder, argument)
    builder
  }
}
