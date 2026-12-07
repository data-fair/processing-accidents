import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import FormData from 'form-data'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { OUTPUT_FILE } from './process.ts'
import schema from './schema.json' with { type: 'json' }

export const displayBytes = (aSize: number): string => {
  aSize = Math.abs(parseInt(String(aSize), 10))
  if (aSize === 0) return '0 octets'
  const def: [number, string][] = [[1, 'octets'], [1000, 'ko'], [1000 * 1000, 'Mo'], [1000 * 1000 * 1000, 'Go'], [1000 * 1000 * 1000 * 1000, 'To'], [1000 * 1000 * 1000 * 1000 * 1000, 'Po']]
  for (let i = 0; i < def.length; i++) {
    if (aSize < def[i][0]) return (aSize / def[i - 1][0]).toLocaleString() + ' ' + def[i - 1][1]
  }
  return aSize + ' octets'
}

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: ProcessingContext<ProcessingConfig>['log'],
  patchConfig: ProcessingContext<ProcessingConfig>['patchConfig']
): Promise<void> => {
  const formData = new FormData()

  if (processingConfig.datasetMode === 'update') {
    await log.step('Mise à jour du jeu de données')
  } else {
    formData.append('schema', JSON.stringify(schema))
    formData.append('title', processingConfig.datasetTitle || 'Accidents des mobilités légères')
    formData.append('description', 'Victimes des accidents corporels de la circulation routière (fichier BAAC) circulant à vélo, à vélo à assistance électrique (VAE) ou en engin de déplacement personnel (EDP, avec ou sans moteur) : une ligne par victime.')
    formData.append('keywords', JSON.stringify(['accidents', 'sécurité routière', 'BAAC', 'mobilités légères', 'micromobilité', 'vélo', 'VAE', 'trottinette', 'EDP', 'EDPM']))
    await log.step('Création du jeu de données')
  }

  const filePath = path.join(tmpDir, OUTPUT_FILE)
  formData.append('file', fs.createReadStream(filePath), { filename: OUTPUT_FILE })

  const contentLength = await promisify(formData.getLength).call(formData)
  await log.info(`Chargement de (${displayBytes(contentLength)})`)

  const datasetId = processingConfig.datasetMode === 'update' ? processingConfig.dataset?.id : undefined
  const dataset = (await axios({
    method: 'post',
    url: datasetId ? `api/v1/datasets/${datasetId}` : 'api/v1/datasets',
    data: formData,
    maxContentLength: Infinity,
    maxBodyLength: Infinity,
    headers: { ...formData.getHeaders(), 'content-length': contentLength }
  })).data

  if (processingConfig.datasetMode === 'update') {
    await log.info(`jeu de données mis à jour, id="${dataset.id}", title="${dataset.title}"`)
  } else {
    await log.info(`jeu de données créé, id="${dataset.id}", title="${dataset.title}"`)
    await patchConfig({ datasetMode: 'update', dataset: { id: dataset.id, title: dataset.title } })
  }
}
