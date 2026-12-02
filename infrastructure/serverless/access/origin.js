module.exports.domain = async ({ resolveVariable }) => {
  const address = await resolveVariable(
    `ssm:/${process.env.DEPLOY_APP}-platform/ElasticIp`
  )
  return `ec2-${address.replaceAll('.', '-')}.compute-1.amazonaws.com`
}
