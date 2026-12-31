// Foundry resource + project + one pay-per-token model. Keys are disabled: access is Entra ID only.
// Deploy into its own resource group, so cleanup is: az group delete -n <group>
param location string = resourceGroup().location
@description('az ad signed-in-user show --query id -o tsv')
param userObjectId string
param name string = 'paylake-${uniqueString(resourceGroup().id)}'

resource account 'Microsoft.CognitiveServices/accounts@2025-06-01' = {
  name: name
  location: location
  kind: 'AIServices'
  sku: { name: 'S0' }
  identity: { type: 'SystemAssigned' }
  properties: {
    customSubDomainName: name
    allowProjectManagement: true
    disableLocalAuth: true
    publicNetworkAccess: 'Enabled'
  }
}

resource model 'Microsoft.CognitiveServices/accounts/deployments@2025-06-01' = {
  parent: account
  name: 'gpt-4.1-mini'
  sku: { name: 'GlobalStandard', capacity: 50 } // rate limit in 1K tokens/minute, not a reserved cost
  properties: { model: { format: 'OpenAI', name: 'gpt-4.1-mini', version: '2025-04-14' } }
}

resource project 'Microsoft.CognitiveServices/accounts/projects@2025-06-01' = {
  parent: account
  name: 'paylake-ops'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {}
  dependsOn: [model]
}

// Azure AI User: create and call agents in this account
resource role 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(account.id, userObjectId, 'azure-ai-user')
  scope: account
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '53ca6127-db72-4b80-b1b0-d745d6d5456d')
    principalId: userObjectId
    principalType: 'User'
  }
}

output accountName string = account.name
output endpoint string = 'https://${account.name}.services.ai.azure.com/api/projects/${project.name}'
