import {
  type Accident, type Person, type Vehicle,
  WEEK_DAYS, MONTHS, characteristicsKeys, placeKeys, personKeys, vehicleKeys, readCsv, keepLightVehicleAccidents
} from './processFormat2021.ts'

// department codes are on 3 digits ("590", "201" for 2A), 2 or 3 characters in later files
const departmentCode = (code: string): string => {
  if (code.length === 2) code = '0' + code
  let c = code.padStart(3, '0')
  if (code === '201') return '2A'
  if (code === '202') return '2B'
  if (c.charAt(2) === '0') c = c.substring(0, 2)
  return c
}

// until May 2007 Paris carries the arrondissement number (1 to 20) instead of its INSEE code 1xx
export const communeCode = (dep: string, com: string): string => {
  const d = (dep.length === 3) ? departmentCode(dep) : dep
  if (d === '75' && Number(com) >= 1 && Number(com) <= 20) com = String(100 + Number(com))
  return d + com.padStart(3, '0').substring(d.length - 2)
}

const latSign = (gps: string): string => (gps === 'R' || gps === 'Y') ? '-' : ''
const lonSign = (gps: string): string => (gps === 'A' || gps === 'G') ? '-' : ''

// files from 2005 to 2018: comma separated (tab in 2009), single secu column, codes to normalise
export default async (year: number, dir: string): Promise<Accident[]> => {
  const accidents: Record<string, Accident> = {}

  for await (const row of readCsv(dir, `caracteristiques-${year}.csv`, (year === 2009) ? '\t' : ',')) {
    if (row.Num_Acc === undefined) continue
    const accident = accidents[row.Num_Acc] = accidents[row.Num_Acc] || ({ vehicles: {} } as unknown as Accident)
    row.dep = departmentCode(row.dep)
    row.com = communeCode(row.dep, row.com)
    row.an = '20' + row.an.padStart(2, '0')
    accident.date = row.an + '-' + row.mois.padStart(2, '0') + '-' + row.jour.padStart(2, '0')
    const date = new Date(accident.date)
    row.jour = WEEK_DAYS[date.getDay()]
    row.mois = MONTHS[date.getMonth()]
    row.hrmn = row.hrmn.padStart(4, '0').substring(0, 2) + ':' + row.hrmn.padStart(4, '0').substring(2)
    // empty or 0 means not geolocated, keep it empty instead of placing the accident at 0,0
    row.lat = Number(row.lat) ? latSign(row.gps) + Number(row.lat) / 100000 : ''
    row.long = Number(row.long) ? lonSign(row.gps) + Number(row.long) / 100000 : ''
    for (const [key, value] of Object.entries(row)) {
      if (characteristicsKeys.has(key)) accident[key] = value
    }
  }

  for await (const row of readCsv(dir, `lieux-${year}.csv`, ',')) {
    if (row.Num_Acc === undefined) continue
    for (let [key, value] of Object.entries(row)) {
      if (placeKeys.has(key)) {
        // 0 was "not filled" before 2019, -1 since
        if ((key === 'circ' || key === 'prof' || key === 'plan' || key === 'surf') && value === '0') value = '-1'
        accidents[row.Num_Acc][key] = value
      }
    }
  }

  for await (const row of readCsv(dir, `vehicules-${year}.csv`, ',')) {
    if (row.Num_Acc === undefined) continue
    const vehicle: Vehicle = accidents[row.Num_Acc].vehicles[row.num_veh] = accidents[row.Num_Acc].vehicles[row.num_veh] || {}
    for (let [key, value] of Object.entries(row)) {
      if (vehicleKeys.has(key)) {
        if ((key === 'catv' || key === 'manv') && value.charAt(0) === '0') value = value.slice(1)
        vehicle[key] = value
      }
    }
    vehicle.id = row.Num_Acc + row.num_veh
  }

  for await (const row of readCsv(dir, `usagers-${year}.csv`, ',')) {
    if (row.Num_Acc === undefined) continue
    const accident = accidents[row.Num_Acc]
    const vehicle: Vehicle = accident.vehicles[row.num_veh] = accident.vehicles[row.num_veh] || {}
    vehicle.persons = vehicle.persons || []
    vehicle.pedestrians = vehicle.pedestrians || []
    const person: Person = {}
    for (const [key, value] of Object.entries(row)) {
      if (personKeys.has(key)) person[key] = value
    }
    person.age = Number(row.an_nais) ? Number(accident.date.substring(0, 4)) - Number(row.an_nais) : ''
    // secu is 2 digits: the equipment, then whether it was used
    person.equipement = (row.secu[0] === undefined) ? 8 : row.secu[0]
    person.secuexist = (row.secu !== '00' && row.secu[1]) ? row.secu[1] : 3
    // a pedestrian is attached to the vehicle that hit them: catu 3 (locp is not reliably filled)
    if (row.catu.trim() === '3') vehicle.pedestrians.push(person)
    else vehicle.persons.push(person)
  }

  return keepLightVehicleAccidents(accidents)
}
