const amqp = require('amqplib/callback_api');
const redis = require('redis');
const fs = require('fs');
const path = require('path');

const client = redis.createClient({
    host: 'redis-server',
    port: 6379
});

const publisher = redis.createClient({
    host: 'redis-server',
    port: 6379
});

client.on('error', (err) => {
    console.log("Error " + err)
});

publisher.on('error', (err) => {
    console.log("Publisher Error " + err)
});

const extensions = {
    "cpp": "cpp",
    "c": "c",
    "java": "java",
    "python3": "py",
    "openJDK-8":"java"
};

const MAX_RUNTIME_FILES = 20;
const MAX_RUNTIME_FILE_BYTES = 1024 * 1024;
const MAX_ARTIFACT_FILES = 20;
const MAX_ARTIFACT_BYTES = 5 * 1024 * 1024;

const TEXT_ARTIFACT_EXTENSIONS = new Set(['txt', 'csv', 'json', 'md', 'log']);
const BINARY_ARTIFACT_EXTENSIONS = new Set(['png', 'jpg', 'jpeg', 'pdf']);

function extensionOf(filePath) {
    const ext = path.extname(filePath || '').toLowerCase().replace(/^\./, '');
    return ext;
}

function artifactMimeType(ext) {
    if (ext === 'png') return 'image/png';
    if (ext === 'jpg' || ext === 'jpeg') return 'image/jpeg';
    if (ext === 'pdf') return 'application/pdf';
    if (ext === 'csv') return 'text/csv';
    if (ext === 'json') return 'application/json';
    if (ext === 'md') return 'text/markdown';
    return 'text/plain';
}

function collectGeneratedArtifacts(json_msg) {
    const tempRoot = path.resolve('./temp');
    const sourceFileName = `${json_msg.filename}.${extensions[json_msg.lang]}`;
    const skipPaths = new Set(['input.txt', 'output.txt', sourceFileName]);

    if (Array.isArray(json_msg.files)) {
        for (const runtimeFile of json_msg.files) {
            const safe = normalizeRuntimeFilePath(runtimeFile && runtimeFile.path);
            if (safe) {
                skipPaths.add(safe);
            }
        }
    }

    const collected = [];
    let totalBytes = 0;

    const walk = (currentDir) => {
        const entries = fs.readdirSync(currentDir, { withFileTypes: true });
        for (const entry of entries) {
            const absolutePath = path.join(currentDir, entry.name);
            const relativePath = path.relative(tempRoot, absolutePath).replace(/\\/g, '/');
            if (!relativePath || skipPaths.has(relativePath)) {
                continue;
            }

            if (entry.isDirectory()) {
                walk(absolutePath);
                continue;
            }

            const ext = extensionOf(relativePath);
            const isText = TEXT_ARTIFACT_EXTENSIONS.has(ext);
            const isBinary = BINARY_ARTIFACT_EXTENSIONS.has(ext);

            if (!isText && !isBinary) {
                continue;
            }

            const stats = fs.statSync(absolutePath);
            if (stats.size <= 0) {
                continue;
            }

            if (collected.length >= MAX_ARTIFACT_FILES || totalBytes + stats.size > MAX_ARTIFACT_BYTES) {
                continue;
            }

            if (isText) {
                const content = fs.readFileSync(absolutePath, 'utf8');
                collected.push({
                    path: relativePath,
                    content,
                    encoding: 'utf8',
                    mimeType: artifactMimeType(ext),
                });
            } else {
                const content = fs.readFileSync(absolutePath).toString('base64');
                collected.push({
                    path: relativePath,
                    content,
                    encoding: 'base64',
                    mimeType: artifactMimeType(ext),
                });
            }

            totalBytes += stats.size;
        }
    };

    try {
        walk(tempRoot);
    } catch (err) {
        console.log('artifact collection error', err);
    }

    return collected;
}

function normalizeRuntimeFilePath(filePath) {
    if (typeof filePath !== 'string' || !filePath.trim()) return null;
    const normalized = path.posix.normalize(filePath.replace(/\\/g, '/')).replace(/^\/+/, '');
    if (!normalized || normalized.startsWith('..') || normalized.includes('/../')) return null;
    return normalized;
}

function writeRuntimeFiles(runtimeFiles, cb) {
    if (!Array.isArray(runtimeFiles) || runtimeFiles.length === 0) {
        cb(null);
        return;
    }

    if (runtimeFiles.length > MAX_RUNTIME_FILES) {
        cb(new Error(`Too many runtime files. Max ${MAX_RUNTIME_FILES}`));
        return;
    }

    let pending = runtimeFiles.length;
    let failed = false;

    const done = (err) => {
        if (failed) return;
        if (err) {
            failed = true;
            cb(err);
            return;
        }
        pending -= 1;
        if (pending === 0) cb(null);
    };

    for (const file of runtimeFiles) {
        const safePath = normalizeRuntimeFilePath(file && file.path);
        const content = file && typeof file.content === 'string' ? file.content : null;

        if (!safePath || content === null) {
            done(new Error('Invalid runtime file payload'));
            continue;
        }

        if (Buffer.byteLength(content, 'utf8') > MAX_RUNTIME_FILE_BYTES) {
            done(new Error(`Runtime file too large: ${safePath}`));
            continue;
        }

        const targetPath = path.join('./temp', safePath);
        fs.mkdir(path.dirname(targetPath), { recursive: true }, (mkErr) => {
            if (mkErr) {
                done(mkErr);
                return;
            }

            fs.writeFile(targetPath, content, (writeErr) => {
                done(writeErr || null);
            });
        });
    }
}


function runCode(json_msg, channel, msg) {
    // console.log('message acknowledged')
    // channel.ack(msg);

    client.setex(json_msg.filename.toString(), 300, '{"status":"Processing"}');

    let command = "python3 run.py " + json_msg.filename + " " + extensions[json_msg.lang] + " " + json_msg.timeout;


    // writing the input.txt file
    fs.writeFile("./temp/input.txt", json_msg.stdin.toString(), function (err1) {
        if (err1){
            console.log("in err1")
            console.log(err1)
            deletingTempFiles()
        }else {
            // writing the source file
            fs.writeFile("./temp/" + json_msg.filename + "." + extensions[json_msg.lang], json_msg.src, function (err2) {
                if (err2){
                    console.log("in err2")
                    console.log(err2)
                    deletingTempFiles()
                }
                else {
                    writeRuntimeFiles(json_msg.files, function (runtimeErr) {
                        if (runtimeErr) {
                            console.log("in runtime files write error")
                            console.log(runtimeErr)

                            let result = {
                                'output': runtimeErr.message || 'Failed to write runtime files',
                                'status': "Failed",
                                'stderr': runtimeErr.message || '',
                                'submission_id': json_msg.filename
                            }

                            channel.ack(msg);
                            client.setex(json_msg.filename.toString(), 300, JSON.stringify(result));
                            publisher.publish('execution_result', JSON.stringify(result));
                            deletingTempFiles();
                            return;
                        }

                        const {exec} = require('child_process');
                        // executing the command
                        exec(command, (err3, stdout, stderr) => {
                        if (err3) {
                            console.log("in err3")
                            console.log(err3);

                            fs.readFile("./temp/output.txt", "utf8", function (readErr, contents) {
                                const detailedOutput = !readErr && contents && contents.trim().length > 0
                                    ? contents
                                    : ((stdout || "") + (stderr || "") || err3.message);

                                let result = {
                                    'output': detailedOutput,
                                    'status': "Failed",
                                    'stderr': stderr || "",
                                    'submission_id': json_msg.filename,
                                    'artifacts': collectGeneratedArtifacts(json_msg)
                                }

                                channel.ack(msg);
                                client.setex(json_msg.filename.toString(), 300, JSON.stringify(result));
                                publisher.publish('execution_result', JSON.stringify(result));
                                deletingTempFiles();
                            })
                        } else {

                            console.log(`-------------------------${json_msg.lang}-------------------------------`)

                            // for showing file size
                            let fileSizeInBytes = 0;
                            try {
                                let stats = fs.statSync("./temp/output.txt")
                                fileSizeInBytes = stats.size;
                            } catch (errStat) {
                                console.log(errStat)
                            }
                            // Convert the file size to megabytes (optional)
                            let fileSizeInMegabytes = fileSizeInBytes / (1024*1024);
                            console.log(`-------------------filesize: ${fileSizeInBytes} bytes------------------`)
                            console.log(`-------------------filesize: ${fileSizeInMegabytes} mb-----------------`)

                            // console.log(stdout);
                            // console.log(stderr);
                            fs.readFile("./temp/output.txt", "utf8", function (err4, contents) {

                                if (err4){
                                    console.log(err4);
                                    let result = {
                                        'output': (stdout || "") + (stderr || "") || "Execution failed",
                                        'status': "Failed",
                                        'stderr': stderr || "",
                                        'submission_id': json_msg.filename,
                                        'artifacts': collectGeneratedArtifacts(json_msg)
                                    }

                                    client.setex(json_msg.filename.toString(), 300, JSON.stringify(result));
                                    publisher.publish('execution_result', JSON.stringify(result));
                                    channel.ack(msg);
                                    deletingTempFiles();
                                }
                                else {
                                    
                                    let result = {
                                        'output': contents,
                                        'status':stdout,
                                        'stderr':stderr,
                                        'submission_id': json_msg.filename,
                                        'artifacts': collectGeneratedArtifacts(json_msg)
                                    }

                                    contents = null;

                                    // console.log(result);
                                    client.setex(json_msg.filename.toString(), 300, JSON.stringify(result));
                                    publisher.publish('execution_result', JSON.stringify(result));

                                    console.log('message acknowledged')
                                    channel.ack(msg);

                                    // now we have to delete the files inside the temp folder
                                    deletingTempFiles()
                                    
                                }
                            })
                        }
                    })
                    });
                }
            })
        }
    })
}


function deletingTempFiles(){
    // Use shell cleanup for compatibility with older Node runtimes.
    const { exec } = require('child_process');
    exec('rm -rf ./temp && mkdir -p ./temp', (err5) => {
        if (err5) {
            console.log(err5);
        }
    });

}



function createFiles(json_msg, channel, msg) {
    // console.log('message acknowledged')
    // channel.ack(msg);

    fs.writeFile("./temp/" + json_msg.filename + "." + extensions[json_msg.lang], "" , function (err) {
        if (err) {
            console.log(err);
            throw err;
        } else {
            console.log('Source file created');
            fs.writeFile("./temp/input.txt", "", function (err1) {
                if (err1)
                    console.log(err1);
                else {
                    console.log('Input file created')
                    fs.writeFile("./temp/output.txt", "", function (err2) {
                        if (err2)
                            console.log(err2);
                        else {
                            console.log('Output file created')

                            // now running the files
                            runCode(json_msg, channel, msg);
                        }
                    })
                }
            })
        }
    })
}

// for rabbitmq
amqp.connect("amqp://rabbitmq:5672", (error0, connection) => {
    if (error0) {
        console.log('An error occured while connecting rabbitmq');
        console.log(error0);
    }
    connection.createChannel(function (error1, channel) {
        if (error1) {
            console.log('An error occured while creating channel');
            console.log(error1);
        }

        var queue = 'task_queue';

        channel.assertQueue(queue, {
            durable: false
        });



        channel.prefetch(1);
        console.log("[*] Waiting for messages in %s. To exit press CTRL+C", queue);


        channel.consume(queue, function (msg) {
            console.log('[x] Worker 01');

            // converting message to string and then to json object
            json_msg = JSON.parse(msg.content.toString())
            // console.log("[x] Received %s", json_msg.src);
            console.log("[x] Received %s", json_msg.filename);

            // when we will receive a message we will create files
            createFiles(json_msg, channel, msg);

        }, {
            // automatic acknowledgment mode,
            // see https://www.rabbitmq.com/confirms.html for details
            noAck: false
        });


    });
})