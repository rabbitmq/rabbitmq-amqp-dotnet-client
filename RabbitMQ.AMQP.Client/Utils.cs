// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using System.Web;
using Amqp.Framing;
using Amqp.Types;

namespace RabbitMQ.AMQP.Client
{
    internal enum DeliveryMode
    {
        AtMostOnce,
        AtLeastOnce
    }

    internal static class Utils
    {
        private const string DefaultPrefix = "client.gen-";

#if NET6_0_OR_GREATER
        private static readonly Random s_random = Random.Shared;
#else
        [ThreadStatic] private static Random? s_random;
#endif

        internal static int RandomNext(int minValue = 0, int maxValue = 1024)
        {
#if NET6_0_OR_GREATER
            return s_random.Next(minValue, maxValue);
#else
            s_random ??= new Random();
            return s_random.Next(minValue, maxValue);
#endif
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static TaskCompletionSource<T> CreateTaskCompletionSource<T>()
        {
            return new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal static string GenerateQueueName()
        {
            return GenerateName(DefaultPrefix);
        }

        internal static string GenerateName(string prefix)
        {
            string uuidStr = Guid.NewGuid().ToString();
            byte[] uuidBytes = Encoding.ASCII.GetBytes(uuidStr);
            var md5 = MD5.Create();
            byte[] digest = md5.ComputeHash(uuidBytes);
            return prefix + Convert.ToBase64String(digest)
                .Replace('+', '-')
                .Replace('/', '_')
                .Replace("=", "");
        }

        private const string RejectedByQueueInfoKey = "queue";
        private const string RejectedReason = "reason";

        internal static Error? ConvertError(Amqp.Framing.Error? sourceError)
        {
            Error? resultError = null;

            if (sourceError != null)
            {
                resultError = new Error(sourceError.Condition.ToString(), sourceError.Description);
            }

            return resultError;
        }

        internal static AmqpMessageRejectedException? ConvertToAmqpMessageRejectedException(
            Amqp.Framing.Error? sourceError)
        {
            if (sourceError == null)
            {
                return null;
            }

            string? rejectedBy = null;
            if (sourceError.Info != null && sourceError.Info.ContainsKey(new Symbol(RejectedByQueueInfoKey)))
            {
                rejectedBy = sourceError.Info[new Symbol(RejectedByQueueInfoKey)]?.ToString();
            }

            string? reason = null;
            if (sourceError.Info != null && sourceError.Info.ContainsKey(new Symbol(RejectedReason)))
            {
                reason = sourceError.Info[new Symbol(RejectedReason)]?.ToString();
            }

            string message = sourceError.Description ?? "Message has been rejected";
            return new AmqpMessageRejectedException(message, rejectedBy, reason);
        }

        internal static void ValidateNonNegative(string label, long value, long max)
        {
            if (value < 0)
            {
                throw new ArgumentException($"'{label}' must be greater than or equal to 0");
            }

            if (max > 0)
            {
                if (value > max)
                {
                    throw new ArgumentException($"'{label}' must be lesser than {max}");
                }
            }
        }

        internal static void ValidatePositive(string label, long value, long max)
        {
            if (value <= 0)
            {
                throw new ArgumentException($"'{label}' must be greater than or equal to 0");
            }

            if (max >= 0)
            {
                if (value > max)
                {
                    throw new ArgumentException($"'{label}' must be lesser than {max}");
                }
            }
        }

        /// <summary>
        /// x-delayed-retry-type is required if any of x-delayed-retry-min, x-delayed-retry-max, or x-delayed-redelivery-max is set.
        /// </summary>
        /// <param name="queueArguments"></param>
        /// <exception cref="InvalidOperationException"></exception>
        internal static void ValidateRetryParameters(Map queueArguments)
        {
            if (!IsQuorum(queueArguments))
            {
                return;
            }

            if (queueArguments["x-delayed-retry-min"] is null
                && queueArguments["x-delayed-retry-max"] is null)
            {
                return;
            }

            if (queueArguments["x-delayed-retry-type"] is null)
            {
                throw new InvalidOperationException(
                    "x-delayed-retry-min, x-delayed-retry-max, and x-delivery-limit require x-delayed-retry-type to be set");
            }
        }

        internal static bool IsQuorum(Map queueArguments)
        {
            return string.Compare(queueArguments["x-queue-type"]?.ToString(), nameof(QueueType.QUORUM),
                StringComparison.OrdinalIgnoreCase) == 0;
        }

        internal static bool IsStream(Map queueArguments)
        {
            return string.Compare(queueArguments["x-queue-type"]?.ToString(), nameof(QueueType.STREAM),
                StringComparison.OrdinalIgnoreCase) == 0;
        }

        internal static bool IsJms(Map queueArguments)
        {
            return string.Compare(queueArguments["x-queue-type"]?.ToString(), nameof(QueueType.JMS),
                StringComparison.OrdinalIgnoreCase) == 0;
        }

        internal static void ValidatePositive(string label, long value)
        {
            if (value <= 0)
            {
                throw new ArgumentException($"'{label}' must be greater than or equal to 0");
            }
        }

        internal static Attach CreateDirectReplyToAttach(Guid linkId, Map? sourceFilter = null)
        {
            // Attach{name='receiver-ID:f99ef5a7-7b91-48cb-a52e-d86e6f14f33b:3:2:1:1',
            // handle=null, role=RECEIVER, sndSettleMode=SETTLED, rcvSettleMode=FIRST,
            // source=Source{address='null', durable=NONE, expiryPolicy=LINK_DETACH, timeout=0,
            // dynamic=true, dynamicNodeProperties=null, distributionMode=null, filter=null,
            // defaultOutcome=Modified{deliveryFailed=true, undeliverableHere=false, messageAnnotations=null},
            // outcomes=[amqp:accepted:list, amqp:rejected:list, amqp:released:list, amqp:modified:list],
            // capabilities=[rabbitmq:volatile-queue]}, target=Target{address='null', durable=NONE,
            // expiryPolicy=SESSION_END, timeout=0, dynamic=false, dynamicNodeProperties=null, capabilities=null},
            // unsettled=null, incompleteUnsettled=null, initialDeliveryCount=null, maxMessageSize=null, offeredCapabilities=null,
            // desiredCapabilities=null, properties=null}

            var a = new Attach()
            {
                SndSettleMode = SenderSettleMode.Settled,
                // LinkName = $"receiver-ID:{linkId.ToString()}",
                RcvSettleMode = ReceiverSettleMode.First,
                Source = new Source()
                {
                    Capabilities = new Symbol[] { new("rabbitmq:volatile-queue") },
                    ExpiryPolicy = new Symbol("link-detach"),
                    Dynamic = true,
                    Timeout = 0,
                    FilterSet = sourceFilter,
                    DefaultOutcome = new Modified() { DeliveryFailed = true, UndeliverableHere = false, }
                },
                // Target = new Target()
                // {
                //     ExpiryPolicy = new Symbol("SESSION_END"),
                //     Dynamic = false,
                //     Durable = 0,
                // },
            };
            return a;
        }

        internal static Fields? CreateConsumerAttachProperties(uint? consumerTimeoutMilliseconds, int? priority)
        {
            if (consumerTimeoutMilliseconds is null && priority is null)
            {
                return null;
            }

            var properties = new Fields();
            if (consumerTimeoutMilliseconds is { } timeoutMs)
            {
                properties.Add(new Symbol(Consts.RabbitMqConsumerTimeoutProperty), timeoutMs);
            }

            if (priority is { } consumerPriority)
            {
                properties.Add(new Symbol(Consts.RabbitMqPriorityProperty), consumerPriority);
            }

            return properties;
        }

        internal static Attach CreateAttach(string? address,
            DeliveryMode deliveryMode, Guid linkId, Map? sourceFilter = null, bool preSettled = false,
            Fields? attachProperties = null)
        {
            SenderSettleMode sndSettleMode;
            ReceiverSettleMode rcvSettleMode;

            if (preSettled)
            {
                // Pre-settled mode: AT_MOST_ONCE with auto-settle. In this mode, deliveryMode is ignored.
                sndSettleMode = SenderSettleMode.Settled;
                rcvSettleMode = ReceiverSettleMode.Second;
            }
            else
            {
                sndSettleMode = deliveryMode == DeliveryMode.AtMostOnce
                    ? SenderSettleMode.Settled
                    : SenderSettleMode.Unsettled;
                rcvSettleMode = ReceiverSettleMode.First;
            }

            var attach = new Attach
            {
                SndSettleMode = sndSettleMode,
                RcvSettleMode = rcvSettleMode,
                LinkName = linkId.ToString(),
                Properties = attachProperties,
                // Role = true,
                Target = new Target()
                {
                    Address = address,
                    ExpiryPolicy = new Symbol("SESSION_END"),
                    Dynamic = false,
                    Durable = 0,
                },
                Source = new Source()
                {
                    Address = address,
                    ExpiryPolicy = new Symbol("LINK_DETACH"),
                    Timeout = 0,
                    Dynamic = false,
                    Durable = 0,
                    FilterSet = sourceFilter,
                }
            };
            return attach;
        }

        internal static string? EncodePathSegment(string url)
        {
            return PercentCodec.EncodePathSegment(url);
        }

        internal static string? DecodePathSegment(string url)
        {
            return PercentCodec.DecodePathSegment(url);
        }

        internal static string EncodeHttpParameter(string url)
        {
            return HttpUtility.UrlEncode(url);
        }

        internal static bool CompareMap(Map map1, Map map2)
        {
            if (map1.Count != map2.Count)
            {
                return false;
            }

            foreach (object? key in map1.Keys)
            {
                if (!map2.ContainsKey(key))
                {
                    return false;
                }

                if (!map1[key].Equals(map2[key]))
                {
                    return false;
                }
            }

            return true;
        }

        internal static bool IsValidScheme(string scheme)
        {
            if (scheme.Equals("amqp", StringComparison.InvariantCultureIgnoreCase) ||
                scheme.Equals("amqps", StringComparison.InvariantCultureIgnoreCase) ||
                scheme.Equals("ws", StringComparison.InvariantCultureIgnoreCase) ||
                scheme.Equals("wss", StringComparison.InvariantCultureIgnoreCase))
            {
                return true;
            }
            else
            {
                return false;
            }
        }

        internal static bool IsWebSocketScheme(string scheme) =>
            scheme.Equals("ws", StringComparison.InvariantCultureIgnoreCase) ||
            scheme.Equals("wss", StringComparison.InvariantCultureIgnoreCase);

        internal static void ValidateMessageAnnotations(Dictionary<string, object> annotations)
        {
            foreach (KeyValuePair<string, object> kvp in annotations)
            {
                ValidateMessageAnnotationKey(kvp.Key);
            }
        }

        internal const int MaxDeferralTokenBytes = 256;

        /// <summary>
        /// Validates the arguments of <c>IContext.Defer</c> and builds the modified-outcome annotations.
        /// Throws before anything is settled.
        /// </summary>
        internal static Dictionary<string, object> BuildDeferralAnnotations(
            bool deferralSupported, string deferralToken, TimeSpan? delay, DateTimeOffset? deliveryTime)
        {
            if (!deferralSupported)
            {
                throw new NotSupportedException(
                    "Deferral tokens (x-opt-deferral-token) are not supported by this broker. " +
                    "They require RabbitMQ 4.4 or later.");
            }

            if (string.IsNullOrEmpty(deferralToken))
            {
                throw new ArgumentException("The deferral token must not be null or empty.", nameof(deferralToken));
            }

            if (Encoding.UTF8.GetByteCount(deferralToken) > MaxDeferralTokenBytes)
            {
                throw new ArgumentException(
                    $"The deferral token must be at most {MaxDeferralTokenBytes} UTF-8 bytes.", nameof(deferralToken));
            }

            DateTimeOffset now = DateTimeOffset.UtcNow;
            DateTimeOffset when;
            if (delay.HasValue)
            {
                if (delay.Value <= TimeSpan.Zero)
                {
                    throw new ArgumentOutOfRangeException(nameof(delay), "The delay must be greater than zero.");
                }

                when = now.Add(delay.Value);
            }
            else
            {
                when = deliveryTime!.Value;
                if (when <= now)
                {
                    throw new ArgumentOutOfRangeException(nameof(deliveryTime),
                        "The delivery time must be in the future.");
                }
            }

            return new Dictionary<string, object>
            {
                ["x-opt-delivery-time"] = when.ToUnixTimeMilliseconds() + (when > DateTimeOffset.FromUnixTimeMilliseconds(when.ToUnixTimeMilliseconds()) ? 1 : 0),
                ["x-opt-deferral-token"] = deferralToken
            };
        }

        internal static void ValidateMessageAnnotationKey(string key)
        {
            if (!key.StartsWith("x-"))
            {
                throw new ArgumentOutOfRangeException($"Message annotation key must start with 'x-': {key}");
            }
        }

        /// <summary>
        /// This function is used to wait until a condition is met.
        /// with a backoff strategy. Useful for waiting on a condition during a reconnection for example
        /// </summary>
        /// <param name="func">The function to test</param>
        /// <param name="callBack">Call back to check what's happening</param>
        /// <param name="retries">Number of retries</param>
        internal static async Task WaitWithBackOffUntilFuncAsync(
            Func<Task<bool>> func, Action<bool, TimeSpan> callBack, ushort retries = 10)
        {
            TimeSpan backOffTimeSpan = TimeSpan.FromSeconds(5);

            while (false == await func().ConfigureAwait(false))
            {
                callBack(false, backOffTimeSpan);
                await Task.Delay(backOffTimeSpan).ConfigureAwait(false);
                backOffTimeSpan = TimeSpan.FromSeconds(backOffTimeSpan.TotalSeconds * 2);

                --retries;
                if (retries == 0)
                {
                    throw new TimeoutException("Timeout waiting for condition to be met");
                }
            }

            callBack(true, backOffTimeSpan);
        }

        internal static bool SupportsFilterExpressions(string brokerVersion)
        {
            return Is4_1_OrMore(brokerVersion);
        }

        internal static bool Is4_0_OrMore(string brokerVersion)
        {
            return VersionCompare(CurrentVersion(brokerVersion), "4.0.0") >= 0;
        }

        internal static bool Is4_1_OrMore(string brokerVersion)
        {
            return VersionCompare(CurrentVersion(brokerVersion), "4.1.0") >= 0;
        }

        internal static bool Is4_2_OrMore(string brokerVersion)
        {
            return VersionCompare(CurrentVersion(brokerVersion), "4.2.0") >= 0;
        }

        internal static bool Is4_3_OrMore(string brokerVersion)
        {
            return VersionCompare(CurrentVersion(brokerVersion), "4.3.0") >= 0;
        }

        internal static bool Is4_4_OrMore(string brokerVersion)
        {
            return VersionCompare(CurrentVersion(brokerVersion), "4.4.0") >= 0;
        }

        // Tanzu RabbitMQ dev/snapshot builds embed the real version after a "v" marker
        // in the build-metadata segment, e.g. "tanzu+rabbitmq.v4.3.0.dev.1.2065.gce35d08" -> "4.3.0"
        private static readonly Regex s_tanzuVersionRegex =
            new Regex(@"\+.*v(\d+(?:\.\d+)+)", RegexOptions.Compiled);

        private static string CurrentVersion(string currentVersion)
        {
            Match tanzuMatch = s_tanzuVersionRegex.Match(currentVersion);
            if (tanzuMatch.Success)
            {
                return tanzuMatch.Groups[1].Value;
            }

            if (currentVersion.Contains("+"))
            {
                currentVersion = currentVersion.Substring(0, currentVersion.IndexOf("+"));
            }

            // alpha (snapshot) versions: 3.7.0~alpha.449-1
            if (currentVersion.Contains("~"))
            {
                currentVersion = currentVersion.Substring(0, currentVersion.IndexOf("~"));
            }

            // alpha (snapshot) versions: 3.7.1-alpha.40
            if (currentVersion.Contains("-"))
            {
                currentVersion = currentVersion.Substring(0, currentVersion.IndexOf("-"));
            }

            return currentVersion;
        }

        /// <summary>
        /// https://stackoverflow.com/questions/6701948/efficient-way-to-compare-version-strings-in-java
        /// </summary>
        private static int VersionCompare(string str1, string str2)
        {
            string[] vals1 = str1.Split('.');
            string[] vals2 = str2.Split('.');
            int i = 0;

            // set index to first non-equal ordinal or length of shortest version string
            while (i < vals1.Length && i < vals2.Length && vals1[i].Equals(vals2[i]))
            {
                i++;
            }

            // compare first non-equal ordinal number
            if (i < vals1.Length && i < vals2.Length)
            {
                if (!int.TryParse(vals1[i], out int val1) || !int.TryParse(vals2[i], out int val2))
                {
                    return -1; // treat unparseable segment as older than the target
                }

                return val1.CompareTo(val2);
            }

            // the strings are equal or one string is a substring of the other
            // e.g. "1.2.3" = "1.2.3" or "1.2.3" < "1.2.3.4"
            return vals1.Length.CompareTo(vals2.Length);
        }
    }

    // TODO why can't we use normal HTTP encoding?
    internal static class PercentCodec
    {
        private const int Radix = 16;
        private static readonly bool[] s_unreserved;

        static PercentCodec()
        {
            s_unreserved = new bool[256];
            for (int i = 'A'; i <= 'Z'; i++)
            {
                s_unreserved[i] = true;
            }

            for (int i = 'a'; i <= 'z'; i++)
            {
                s_unreserved[i] = true;
            }

            for (int i = '0'; i <= '9'; i++)
            {
                s_unreserved[i] = true;
            }

            s_unreserved['-'] = true;
            s_unreserved['.'] = true;
            s_unreserved['_'] = true;
            s_unreserved['~'] = true;
        }

        private static int HexValue(char ch)
        {
            return ch switch
            {
                >= '0' and <= '9' => ch - '0',
                >= 'A' and <= 'F' => ch - 'A' + 10,
                >= 'a' and <= 'f' => ch - 'a' + 10,
                _ => -1
            };
        }

        internal static string? DecodePathSegment(string? segment)
        {
            if (segment == null)
            {
                return null;
            }

            var bytes = new List<byte>(segment.Length);
            for (int i = 0; i < segment.Length; i++)
            {
                char c = segment[i];
                if (c == '%')
                {
                    if (i + 2 >= segment.Length)
                    {
                        throw new FormatException("Invalid percent-encoding: incomplete escape sequence.");
                    }

                    int hi = HexValue(segment[i + 1]);
                    int lo = HexValue(segment[i + 2]);
                    if (hi < 0 || lo < 0)
                    {
                        throw new FormatException($"Invalid percent-encoding: '{segment.Substring(i, 3)}'.");
                    }

                    bytes.Add((byte)((hi << 4) | lo));
                    i += 2;
                }
                else
                {
                    // Append UTF-8 encoding of the character (handles non-ASCII chars)
                    if (c <= 0x7F)
                    {
                        bytes.Add((byte)c);
                    }
                    else
                    {
                        bytes.AddRange(Encoding.UTF8.GetBytes(new[] { c }));
                    }
                }
            }

            return Encoding.UTF8.GetString(bytes.ToArray());
        }

        internal static string? EncodePathSegment(string? segment)
        {
            if (segment == null)
            {
                return null;
            }

            StringBuilder buf = new();
            byte[] bytes = Encoding.UTF8.GetBytes(segment);

            foreach (byte b in bytes)
            {
                if (s_unreserved[b])
                {
                    buf.Append((char)b);
                }
                else
                {
                    buf.Append('%');
                    char hex1 = char.ToUpper(Convert.ToChar((b >> 4).ToString("X")[0]));
                    char hex2 = char.ToUpper(Convert.ToChar((b & 0xF).ToString("X")[0]));
                    buf.Append(hex1);
                    buf.Append(hex2);
                }
            }

            return buf.ToString();
        }
    }
}
