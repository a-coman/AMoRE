const fs = require('fs');
const path = require('path');
class ObservationReporter {
  constructor(options = {}) { this.outputDir = options.outputDir ?? '.'; this.traces = []; }
  onTestEnd(test, result) {
    for (const trace of result.attachments.filter(item => item.name === 'trace' && item.path)) {
      this.traces.push({ role: test.title === 'follow_up' ? 'follow_up' : 'source', path: trace.path });
    }
    fs.writeFileSync(path.join(this.outputDir, 'traces.json'), JSON.stringify(this.traces));
    const attachment = result.attachments.find(item => item.name === 'observation');
    if (!attachment?.body) return;
    fs.writeFileSync(path.join(this.outputDir, `${test.title}.observation.json`),
      Buffer.isBuffer(attachment.body) ? attachment.body : Buffer.from(attachment.body));
  }
  onEnd() { fs.writeFileSync(path.join(this.outputDir, 'traces.json'), JSON.stringify(this.traces)); }
}
module.exports = ObservationReporter;
