import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import FormData from 'form-data'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { OUTPUT_FILE, keptVehicleTypes, listYears } from './process.ts'
import { datasetMetadata } from './metadata.ts'
import schema from './schema.json' with { type: 'json' }

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: ProcessingContext<ProcessingConfig>['log'],
  patchConfig: ProcessingContext<ProcessingConfig>['patchConfig']
): Promise<void> => {
  const datasetId = processingConfig.datasetMode === 'update' ? processingConfig.dataset?.id : undefined
  const formData = new FormData()
  if (datasetId) {
    await log.step('Updating the dataset')
  } else {
    await log.step('Creating the dataset')
    formData.append('schema', JSON.stringify(schema))
    formData.append('title', processingConfig.datasetTitle || 'Accidents des mobilités légères')
  }
  formData.append('file', fs.createReadStream(path.join(tmpDir, OUTPUT_FILE)), { filename: OUTPUT_FILE })
  const contentLength = await promisify(formData.getLength).call(formData)
  await log.info(`Uploading ${(contentLength / 1000 / 1000).toFixed(1)} MB`)

  const dataset = (await axios({
    method: 'post',
    url: datasetId ? `api/v1/datasets/${datasetId}` : 'api/v1/datasets',
    data: formData,
    maxContentLength: Infinity,
    maxBodyLength: Infinity,
    headers: { ...formData.getHeaders(), 'content-length': contentLength }
  })).data
  await log.info(`Dataset ${datasetId ? 'updated' : 'created'}, id="${dataset.id}", title="${dataset.title}"`)

  await log.step('Updating the dataset metadata')
  const department = processingConfig.filter ? String(processingConfig.filter).padStart(2, '0') : undefined
  await axios.patch(`api/v1/datasets/${dataset.id}`, datasetMetadata(keptVehicleTypes(processingConfig), await listYears(tmpDir), department))

  if (!datasetId) await patchConfig({ datasetMode: 'update', dataset: { id: dataset.id, title: dataset.title } })
}
